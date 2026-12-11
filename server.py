import asyncio
import json

import gi

gi.require_version("Gst", "1.0")

from gi.repository import Gst
from gi.events import GLibEventLoop

server_host = "localhost"
communication_port = 5000
camera_info = {
    "camera1": {
        "device": "/dev/v4l/by-path/pci-0000:00:14.0-usbv2-0:3:1.0-video-index2",
        "width": 1920,
        "height": 1080,
        "framerate": 30,
        "port": 5001,
    },
    "camera2": {
        "device": "/dev/v4l/by-path/pci-0000:00:14.0-usbv2-0:5:1.0-video-index2",
        "width": 1920,
        "height": 1080,
        "framerate": 30,
        "port": 5002,
    },
    "camera3": {
        "device": "/dev/null",
        "width": 1920,
        "height": 1080,
        "framerate": 30,
        "port": 5003,
    },
    "camera4": {
        "device": "/dev/null",
        "width": 1920,
        "height": 1080,
        "framerate": 30,
        "port": 5004,
    },
}

"""
USB Camera Paths

Laptop:
- Back Left:  /dev/v4l/by-path/pci-0000:00:14.0-usbv2-0:3:1.0-video-index2
- Front Left: /dev/v4l/by-path/pci-0000:00:14.0-usbv2-0:5:1.0-video-index2
- Right:      /dev/v4l/by-path/pci-0000:00:14.0-usbv2-0:4:1.0-video-index2

Raspberry Pi 5:
- Top Left:     /dev/v4l/by-path/platform-xhci-hcd.1-usbv2-0:1:1.0-video-index2
- Top Right:    /dev/v4l/by-path/platform-xhci-hcd.0-usbv2-0:2:1.0-video-index2
- Bottom Left:  /dev/v4l/by-path/platform-xhci-hcd.0-usbv2-0:1:1.0-video-index2
- Bottom Right: /dev/v4l/by-path/platform-xhci-hcd.1-usbv2-0:2:1.0-video-index2
"""

outgoing_data = {
    "message": "Hello client!",
}
send_event = asyncio.Event()

retry_timeout = 1 # seconds
send_frequency = 1/60 # seconds (Hz)

async def receive_data(reader):
    while True:
        try:
            encoded_data = await reader.readline()

            if not encoded_data:
                raise ConnectionError("Client disconnected")

            incoming_data = json.loads(encoded_data.decode("utf-8"))
            print(f"Received data: {incoming_data}")
        
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            print(f"Invalid JSON: {error}")

async def send_data(writer):
    while True:
        writer.write(json.dumps(outgoing_data).encode("utf-8") + b"\n")
        await writer.drain()

        await asyncio.sleep(send_frequency)
        
        await send_event.wait()
        send_event.clear()

async def handle_client(reader, writer):
    address = writer.get_extra_info("peername")
    print(f"Connected to {address}")

    receive_task = asyncio.create_task(receive_data(reader))
    send_task = asyncio.create_task(send_data(writer))

    try:
        await asyncio.wait((receive_task, send_task), return_when=asyncio.FIRST_COMPLETED)

    except OSError as error:
        print(f"Connection error: {error}")

    finally:
        receive_task.cancel()
        send_task.cancel()

        await asyncio.gather(receive_task, send_task, return_exceptions=True)

        writer.close()

        try:
            await writer.wait_closed()
        except OSError:
            pass

        print(f"Disconnected from {address}")

class ServerPipeline:
    def __init__(self, device, port, width, height, framerate):
        self.device = device
        self.port = port
        self.width = width
        self.height = height
        self.framerate = framerate
        self.pipeline = None
        self.stop_event = asyncio.Event()
    
    async def start(self):
        print(f"Starting pipeline {self.device} on {server_host}:{self.port}...")

        self.pipeline = Gst.parse_launch(
            f"v4l2src device={self.device} io-mode=mmap ! "
            f"video/x-h264,alignment=au,width={self.width},height={self.height},framerate={self.framerate}/1 ! "
            "h264parse ! "
            "queue max-size-buffers=1 max-size-bytes=0 max-size-time=0 leaky=downstream ! "
            f"tcpserversink host={server_host} port={self.port} sync=false"
        )

        bus = self.pipeline.get_bus()
        bus.add_signal_watch()
        bus.connect("message", self.on_message)

        while True:
            result = self.pipeline.set_state(Gst.State.PLAYING)

            if result == Gst.StateChangeReturn.SUCCESS or result == Gst.StateChangeReturn.ASYNC:
                print(f"Started pipeline {self.device} on {server_host}:{self.port}")

            await self.stop_event.wait()
            self.stop_event.clear()
            self.pipeline.set_state(Gst.State.NULL)

            print(f"Retrying in {retry_timeout} second(s)...")
            await asyncio.sleep(retry_timeout)

    def on_message(self, bus, message):
        if message.type == Gst.MessageType.ERROR:
            error, debug = message.parse_error()
            print(f"Pipeline error: {error}")
            print(f"Debug info: {debug}")
            self.stop_event.set()
        
        elif message.type == Gst.MessageType.EOS:
            print(f"Pipeline {self.device} on {server_host}:{self.port} reached end-of-stream")
            self.stop_event.set()

class ServerHost:
    def __init__(self):
        self.server = None
        self.client_task = None
        self.camera_tasks = None

    async def start(self):
        print(f"Starting server on {server_host}:{communication_port}...")
        self.server = await asyncio.start_server(self.client_connected, host=server_host, port=communication_port)
        print(f"Server is running")

        camera_pipelines = [ServerPipeline(
            info["device"],
            info["port"],
            info["width"],
            info["height"],
            info["framerate"]
            ) for info in camera_info.values()]

        self.camera_tasks = [asyncio.create_task(pipeline.start()) for pipeline in camera_pipelines]
    
    async def client_connected(self, reader, writer):
        self.client_task = asyncio.create_task(handle_client(reader, writer))
    
    async def stop(self):
        if self.server is not None:
            self.server.close()

            if self.client_task is not None:
                self.client_task.cancel()
                await asyncio.gather(self.client_task, return_exceptions=True)

            await self.server.wait_closed()
        
        if self.camera_tasks is not None:
            for camera_task in self.camera_tasks:
                camera_task.cancel()
                await asyncio.gather(camera_task, return_exceptions=True)

Gst.init(None)
loop = GLibEventLoop()
host = ServerHost()

try:
    with loop:
        loop.run_until_complete(host.start())
        loop.run_forever()

except:
    print("")

finally:
    with loop:
        loop.run_until_complete(host.stop())
    
    print("Closing loop...")
    loop.close()
