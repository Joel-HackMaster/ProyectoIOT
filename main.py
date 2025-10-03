import serial
import json

ser = serial.Serial('COM3', 9600)

while True:
    line = ser.readline().decode('utf-8').strip()
    print(f"Received: {line}")