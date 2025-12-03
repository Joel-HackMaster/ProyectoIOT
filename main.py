import serial
import time
import os
import json
from awscrt import io, mqtt, auth, http
from awsiot import mqtt_connection_builder
from dotenv import load_dotenv

load_dotenv()

SERIAL_PORT = 'COM4'
BAUD_RATE = 9600
UMBRAL_CRITICO = 32.0

ENDPOINT = os.getenv('ENDPOINT_URL')
CLIENT_ID = "my_sensor_v2"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CERT_DIR = os.path.join(BASE_DIR, "cert")

def encontrar_archivo(directorio, final_nombre):
    for archivo in os.listdir(directorio):
        if archivo.endswith(final_nombre):
            return os.path.join(directorio, archivo)
    return None

PATH_TO_ROOT = encontrar_archivo(CERT_DIR, "AmazonRootCA1.pem")
PATH_TO_CERT = encontrar_archivo(CERT_DIR, "certificate.pem.crt")
PATH_TO_KEY = encontrar_archivo(CERT_DIR, "private.pem.key")

TOPIC_DATA = "sensor/dht11/data"
TOPIC_RESPONSE_IA = "sensor/dht11/response"

try:
    ser = serial.Serial(SERIAL_PORT, BAUD_RATE)
    time.sleep(2)
    print(f"Conectado a {SERIAL_PORT} a {BAUD_RATE} baudios")
except serial.SerialException as e:
    print(f"Error al conectar a {SERIAL_PORT}: {e}")
    exit(1)

def on_connection_interrupted(connection, error, **kwargs):
    print(f" [RED] Conexión interrumpida. error: {error}")

def on_connection_resumed(connection, return_code, session_present, **kwargs):
    print(f" [RED] Conexión recuperada. Session Present: {session_present}")

def on_message_received(topic, payload, **kwargs):
    """Aquí llega la orden de la IA (Bedrock/Lambda)"""
    try:
        mensaje = payload.decode('utf-8')
        print(f" [AWS BEDROCK] Mensaje recibido: {mensaje}")
        
        datos = json.loads(mensaje)
        if 'voltaje' in datos:
            voltaje = float(datos['voltaje'])
            print(f" [ACCION] IA sugiere voltaje: {voltaje}V")
            enviar_voltaje_arduino(voltaje)
            
    except Exception as e:
        print(f"Error procesando mensaje: {e}")

def enviar_voltaje_arduino(voltaje):
    comando = f"VOLT:{voltaje:.2f}\n"
    ser.write(comando.encode('utf-8'))
    print(f" [ACCION] Voltaje enviado al Arduino: {voltaje}V")

event_loop_group = io.EventLoopGroup(1)
host_resolver = io.DefaultHostResolver(event_loop_group)
client_bootstrap = io.ClientBootstrap(event_loop_group, host_resolver)

mqtt_connection = mqtt_connection_builder.mtls_from_path(
    endpoint=ENDPOINT,
    cert_filepath=PATH_TO_CERT,
    pri_key_filepath=PATH_TO_KEY,
    ca_filepath=PATH_TO_ROOT,
    on_connection_interrupted=on_connection_interrupted,
    on_connection_resumed=on_connection_resumed,
    client_id=CLIENT_ID,
    clean_session=False,
    keep_alive_secs=30,
    http_proxy_options=None
)

connect_future = mqtt_connection.connect()
connect_future.result()
print(" [AWS] ¡Conectado con Certificados!")

subscribe_future, packet_id = mqtt_connection.subscribe(
    topic=TOPIC_RESPONSE_IA,
    qos=mqtt.QoS.AT_LEAST_ONCE,
    callback=on_message_received
)

subscribe_result = subscribe_future.result()
print(f" [AWS] Escuchando IA en: {TOPIC_RESPONSE_IA}")

try:
    while True:
        if ser.in_waiting > 0:
            line = ser.readline().decode('utf-8').strip()
            
            try:
                data = json.loads(line)
                temp = data.get('temp')
                
                print(f" [SENSOR] T={temp}°C | Hum={data.get('hum')}%")

            
                if temp >= UMBRAL_CRITICO:
                    print(" [!!!] ALERTA: Temp Crítica -> MAX COOLING")
                    enviar_voltaje_arduino(5.0)
                    
                    data['alerta'] = True
                    mqtt_connection.publish(
                        topic=TOPIC_DATA,
                        payload=json.dumps(data),
                        qos=mqtt.QoS.AT_LEAST_ONCE
                    )
                else:
                    mqtt_connection.publish(
                        topic=TOPIC_DATA,
                        payload=json.dumps(data),
                        qos=mqtt.QoS.AT_LEAST_ONCE
                    )
                    print(" [AWS] Enviado a Bedrock...")

            except json.JSONDecodeError:
                pass
            except Exception as e:
                print(f"Error bucle: {e}")
                
except KeyboardInterrupt:
    print("Desconectando...")
    disconnect_future = mqtt_connection.disconnect()
    disconnect_future.result()
    ser.close()