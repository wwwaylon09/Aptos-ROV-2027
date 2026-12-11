#!/usr/bin/env python3

import asyncio
import json

import gi
import evdev

gi.require_version("Gtk", "4.0")
gi.require_version("Gst", "1.0")

from gi.repository import Gtk, Gst, GLib
from gi.events import GLibEventLoop

from evdev import ecodes

server_host = "localhost"
communication_port = 5000
camera_ports = {
    "camera1": 5001,
    "camera2": 5002,
    "camera3": 5003,
    "camera4": 5004,
}

gamepad_path = "/dev/input/by-id/usb-Logitech_Logitech_RumblePad_2_USB-event-joystick"
gamepad_deadband = 0.1

outgoing_data = {
    "message": "Hello server!",
    "left_joystick": [0.0, 0.0],
    "right_joystick": [0.0, 0.0],
    "dpad": [0.0, 0.0],
    "button1": False,
    "button2": False,
    "button3": False,
    "button4": False,
    "button9": False,
    "button10": False,
    "left_bumper": False,
    "right_bumper": False,
    "left_trigger": False,
    "right_trigger": False,
    "left_joystick_button": False,
    "right_joystick_button": False,
}
send_event = asyncio.Event()

retry_timeout = 1 # seconds
send_frequency = 1/60 # seconds (Hz)

async def receive_data(reader):
    while True:
        try:
            encoded_data = await reader.readline()

            if not encoded_data:
                raise ConnectionError("Server disconnected")
            
            incoming_data = json.loads(encoded_data.decode("utf-8"))
            print(f"Received data: {incoming_data}")

        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            print(f"Invalid JSON received: {error}")

async def send_data(writer):
    while True:
        writer.write(json.dumps(outgoing_data).encode("utf-8") + b"\n")
        await writer.drain()

        await asyncio.sleep(send_frequency)
        
        await send_event.wait()
        send_event.clear()

async def normalize_axis(value, min_value, max_value):
    normalized = 2 * ((value - min_value) / (max_value - min_value)) - 1
    if abs(normalized) < gamepad_deadband:
        normalized = 0

    return normalized

class ClientPipeline:
    def __init__(self, port):
        self.port = port
        self.video_picture = Gtk.Picture()
        self.pipeline = None
        self.stop_event = asyncio.Event()

        self.video_picture.set_can_shrink(True)
    
    async def start(self):
        print(f"Connecting to pipeline on {server_host}:{self.port}...")

        self.pipeline = Gst.parse_launch(
            f"tcpclientsrc host={server_host} port={self.port} ! "
            "h264parse ! "
            "video/x-h264,alignment=au ! "
            "avdec_h264 thread-type=slice ! "
            "queue max-size-buffers=1 max-size-bytes=0 max-size-time=0 leaky=downstream ! "
            "videoconvert ! "
            f"gtk4paintablesink name=video_sink sync=false"
        )

        video_sink = self.pipeline.get_by_name("video_sink")
        self.video_picture.set_paintable(video_sink.get_property("paintable"))

        bus = self.pipeline.get_bus()
        bus.add_signal_watch()
        bus.connect("message", self.on_message)
        
        while True:
            result = self.pipeline.set_state(Gst.State.PLAYING)
            
            if result == Gst.StateChangeReturn.SUCCESS or result == Gst.StateChangeReturn.ASYNC:
                print(f"Connected to pipeline on {server_host}:{self.port}")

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
            print(f"Pipeline on {server_host}:{self.port} reached end-of-stream")
            self.stop_event.set()

class ClientApplication(Gtk.Application):
    def __init__(self):
        super().__init__(application_id="dev.kepler.rov_client")

        GLib.set_application_name("ROV Client")

        self.window = None
        self.network_task = None
        self.gamepad_task = None
        self.camera_tasks = None
        self.is_closing = False

    def do_activate(self):
        if self.window is not None:
            self.window.present()
            return

        self.window = Gtk.ApplicationWindow(application=self)
        self.window.connect("close-request", self.on_close_request)

        self.window.set_default_size(1920, 1080)
        self.window.set_icon_name("computer")

        camera_grid = Gtk.Grid()
        camera_grid.set_row_spacing(4)
        camera_grid.set_column_spacing(4)
        camera_grid.set_column_homogeneous(True)
        camera_grid.set_row_homogeneous(True)

        camera_pipelines = {camera: ClientPipeline(port) for camera, port in camera_ports.items()}

        camera_grid.attach(camera_pipelines["camera1"].video_picture, 0, 0, 1, 1)
        camera_grid.attach(camera_pipelines["camera2"].video_picture, 1, 0, 1, 1)
        camera_grid.attach(camera_pipelines["camera3"].video_picture, 0, 1, 1, 1)
        camera_grid.attach(camera_pipelines["camera4"].video_picture, 1, 1, 1, 1)

        self.window.set_child(camera_grid)

        self.window.maximize()
        self.window.present()

        self.network_task = asyncio.create_task(self.handle_network())
        self.gamepad_task = asyncio.create_task(self.handle_gamepad())
        self.camera_tasks = [asyncio.create_task(pipeline.start()) for pipeline in camera_pipelines.values()]
    
    async def handle_network(self):
        while True:
            receive_task = None
            send_task = None
            writer = None

            try:
                print(f"Connecting to server on {server_host}:{communication_port}...")
                reader, writer = await asyncio.open_connection(host=server_host, port=communication_port)
                print(f"Connected to server on {server_host}:{communication_port}")
                
                receive_task = asyncio.create_task(receive_data(reader))
                send_task = asyncio.create_task(send_data(writer))

                await asyncio.wait((receive_task, send_task), return_when=asyncio.FIRST_COMPLETED)
            
            except OSError as error:
                print(f"Network error: {error}")

            finally:
                if receive_task is not None:
                    receive_task.cancel()
                    await asyncio.gather(receive_task, return_exceptions=True)
                
                if send_task is not None:
                    send_task.cancel()
                    await asyncio.gather(send_task, return_exceptions=True)

                if writer is not None:
                    writer.close()

                    try:
                        await writer.wait_closed()
                    except OSError:
                        pass
                    
                    print("Disconnected from server")

            print(f"Retrying in {retry_timeout} second(s)...")
            await asyncio.sleep(retry_timeout)
    
    async def handle_gamepad(self):
        while True:
            gamepad = None

            try:
                print(f"Initializing gamepad at {gamepad_path}...")
                gamepad = evdev.InputDevice(gamepad_path)
                print("Gamepad initialized")
                
                async for event in gamepad.async_read_loop():
                    if event.type == ecodes.EV_ABS:
                        info = gamepad.absinfo(event.code)
                        normalized_value = await normalize_axis(event.value, info.min, info.max)

                        if event.code == ecodes.ABS_X: # Left Joystick X
                            print("Left Joystick X", event.value, normalized_value)
                            outgoing_data["left_joystick"][0] = normalized_value
                            send_event.set()

                        elif event.code == ecodes.ABS_Y: # Left Joystick Y
                            print("Left Joystick Y", event.value, normalized_value)
                            outgoing_data["left_joystick"][1] = normalized_value
                            send_event.set()

                        elif event.code == ecodes.ABS_Z: # Right Joystick X
                            print("Right Joystick X", event.value, normalized_value)

                        elif event.code == ecodes.ABS_RZ: # Right Joystick Y
                            print("Right Joystick Y", event.value, normalized_value)

                        elif event.code == ecodes.ABS_HAT0X: # DPad X
                            print("DPad X", event.value, normalized_value)

                        elif event.code == ecodes.ABS_HAT0Y: # DPad Y
                            print("DPad Y", event.value, normalized_value)

                    elif event.type == ecodes.EV_KEY:
                        if event.code == ecodes.BTN_TRIGGER: # Button 1
                            print("Button 1", event.value)

                        elif event.code == ecodes.BTN_THUMB: # Button 2
                            print("Button 2", event.value)

                        elif event.code == ecodes.BTN_THUMB2: # Button 3
                            print("Button 3", event.value)

                        elif event.code == ecodes.BTN_TOP: # Button 4
                            print("Button 4", event.value)

                        elif event.code == ecodes.BTN_BASE3: # Button 9
                            print("Button 9", event.value)

                        elif event.code == ecodes.BTN_BASE4: # Button 10
                            print("Button 10", event.value)

                        elif event.code == ecodes.BTN_TOP2: # Left Bumper
                            print("Left Bumper", event.value)

                        elif event.code == ecodes.BTN_PINKIE: # Right Bumper 
                            print("Right Bumper", event.value)

                        elif event.code == ecodes.BTN_BASE: # Left Trigger 
                            print("Left Trigger", event.value)

                        elif event.code == ecodes.BTN_BASE2: # Right Trigger 
                            print("Right Trigger", event.value)

                        elif event.code == ecodes.BTN_BASE5: # Left Joystick Button
                            print("Left Joystick Button", event.value)

                        elif event.code == ecodes.BTN_BASE6: # Right Joystick Button
                            print("Right Joystick Button", event.value)


            except OSError as error:
                print(f"Gamepad error: {error}")

            finally:
                if gamepad is not None:
                    gamepad.close()

            print(f"Retrying in {retry_timeout} second(s)...")
            await asyncio.sleep(retry_timeout)
    
    def on_close_request(self, window):
        if not self.is_closing:
            self.is_closing = True
            asyncio.create_task(self.shutdown())
        
        return True
    
    async def shutdown(self):
        if self.network_task is not None:
            self.network_task.cancel()
            await asyncio.gather(self.network_task, return_exceptions=True)
        
        if self.gamepad_task is not None:
            self.gamepad_task.cancel()
            await asyncio.gather(self.gamepad_task, return_exceptions=True)
        
        if self.camera_tasks is not None:
            for camera_task in self.camera_tasks:
                camera_task.cancel()
                await asyncio.gather(camera_task, return_exceptions=True)

        self.window.destroy()
        self.window = None

Gst.init(None)
loop = GLibEventLoop()
app = ClientApplication()

try:
    with loop:
        with loop.running(app.quit):
            app.run()

except KeyboardInterrupt:
    print("")

finally:
    print("Closing loop...")
    loop.close()
