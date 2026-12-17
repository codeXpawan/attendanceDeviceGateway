import json
import uuid
import time
import threading
import paho.mqtt.client as mqtt

# ================= MQTT CONFIGURATION =================

BROKER = "localhost"
PORT = 1883

USERNAME = "admin"
PASSWORD = "12345"

CLIENT_ID = "admin4"

TOKEN = "test"
DEVICE_ID = "KT20251017002"

# Topic configuration
ORDER_TOPIC = f"root/admin/mqtt_testKT20251017002/order/{TOKEN}/{DEVICE_ID}"
RESULT_SERVER_TOPIC = "root/admin/mqtt_testKT20251017002/device/result"
RESULT_TOPIC = f"{RESULT_SERVER_TOPIC}/{TOKEN}/{DEVICE_ID}"
RESULT_DEVICE_TOPIC = f"{RESULT_SERVER_TOPIC}/{TOKEN}/{DEVICE_ID}"
INFO_SERVER_TOPIC = "root/admin/mqtt_testKT20251017002/device/info"
INFO_TOPIC = f"{INFO_SERVER_TOPIC}/{TOKEN}/{DEVICE_ID}"
QUERY_RESPONSE_TIMEOUT_SECONDS = 300
QUERY_RESPONSE_RECEIVED = threading.Event()
SET_ACCESS_RESPONSE_TIMEOUT_SECONDS = 30
SET_ACCESS_RESPONSE_RECEIVED = threading.Event()

# Select a request type supported in build_payload.
REQUEST_TYPE = "employee_add"  # Options: employee_add, employee_update, specificDataUpdate, setAccessSettings, employee_delete, empty, reboot, synchronousOne, employee_get_one, synchronous, employee_get

SINGLE_EMPLOYEE_QUERY_DATA = {
    "employeeNumberId": "66",
    "person": 1,
    "accessRules": 1,
    "face": 1,
    "fingerprint": 1,
    "palmVein": 1,
}

ALL_EMPLOYEES_QUERY_DATA = {
    "person": 1,
    "accessRules": 1,
    "face": 1
}

# For employee_delete, set this to True to delete all personnel. Otherwise,
# EMPLOYEES_TO_DELETE identifies the selected personnel to remove.
DELETE_ALL_EMPLOYEES = False
EMPLOYEES_TO_DELETE = [
    {"employeeId": "ex", "employeeNumberId": "22"}
]

EMPLOYEE_UPDATE_DATA = [
    {
        "employeeId": "15e456e2c99b1ff3",
        "employeeNumberId": "66",
        "employeeName": "Liu Sheng",
        "employeeType": 1,
        "employeeIc": "12345689",
        "employeePassword": "3123",
        "employeeGroupId": "123",
        "employeeGroupName": "Test",
        "employeePhone": "124124124",
        "employeeShold": 0.0,
        "employeeIdentity": "358695824",
        "employeeAddress": "123 Main St",
        "devicePassBean": {
            "devicePassStart": "2026-03-10 08:00:00",
            "devicePassEnd": "2046-03-28 08:00:00",
            "devicePassTimeOver": 1,
            "devicePassNumber": 22,
        },
        "employeePeriod": 1,
        "employeeShift": 1
    }
]

EMPLOYEE_ADD_DATA = [
    {
        "employeeId": "15e456e2c99b1ff4",
        "employeeNumberId": "36",
        "employeeName": "Mr. Liue",
        "employeeType": 0,
        "employeePhone": "124124124",
        "DevicePassBean":{"DevicePassNumber":0,"DevicePassTimeOver":0},
        "FaceType":"photo","EmployeePhotoWay":"path","EmployeePhoto":"http://192.168.50.123:8000/image.jpeg"
    }
]

SPECIFIC_DATA_UPDATE_DATA = {
    "employeeNumberId": "6666",
    "person": 1,
    "accessRules": 1,
    "face": 0,
    "fingerprint": 0,
    "palmVein": 0,
    "employeeName": "Liu Sheng",
    "employeeIc": "12345689",
    "employeePassword": "3123",
    "employeeType": 1,
    "employeeGroupId": "123",
    "employeeGroupName": "Test",
    "employeePhone": "124124124",
    "employeeShold": 0.0,
    "employeeIdentity": "358695824",
    "employeeAddress": "123 Main St",
    "devicePassBean": {
        "devicePassStart": "2026-03-10 08:00:00",
        "devicePassEnd": "2046-03-28 08:00:00",
        "devicePassNumber": 22,
        "devicePassTimeOver": 1,
    },
    "employeePeriod": 6,
    "employeeShift": 1,
}

ACCESS_SETTINGS_DATA = {
    "parameterAuthOpenDoor": 1,
    "parameterStrangerOpenDoor": 0,
    "parameterAccessType": 0,
    "parameterOpenDelay": 5,
    "parameterDoorAlarm": 0,
    "parameterAlarmDelay": 1,
    "parameterKeyOpenDoor": 1,
    "parameterOfflineQr": 1,
    "parameterPersonalPassword": 1,
    "parameterTempPassword": 1,
    "parameterDevicePassword": 0,
    "dayPeriodId1": {
        "startTime1": "08:00",
        "endTime1": "12:00",
        "startTime2": "13:00",
        "endTime2": "18:00",
        "startTime3": "00:00",
        "endTime3": "00:00",
        "startTime4": "00:00",
        "endTime4": "00:00",
        "startTime5": "00:00",
        "endTime5": "00:00",
    },
    "weeklyPeriodId1": {
        "weeklyMon": 1,
        "weeklyTue": 1,
        "weeklyWed": 1,
        "weeklyThur": 1,
        "weeklyFri": 1,
        "weeklySat": 0,
        "weeklySun": 0,
    },
    "opendoor": {
        "opendoorMon": 0,
        "opendoorTue": 0,
        "opendoorWed": 0,
        "opendoorThur": 0,
        "opendoorFri": 0,
        "opendoorSat": 0,
        "opendoorSun": 0,
    },
    "visitorPeriod": {
        "visitorMon": 1,
        "visitorTue": 1,
        "visitorWed": 1,
        "visitorThur": 1,
        "visitorFri": 1,
        "visitorSat": 0,
        "visitorSun": 0,
    },
}


def build_payload(request_type, log_id):
    if request_type == "employee_add":
        if not EMPLOYEE_ADD_DATA:
            raise ValueError("EMPLOYEE_ADD_DATA must not be empty")
        if len(EMPLOYEE_ADD_DATA) > 40:
            raise ValueError("employee_add supports at most 40 personnel")

        required_fields = (
            "employeeId",
            "employeeNumberId",
            "employeeName",
            "employeeType",
        )
        for employee in EMPLOYEE_ADD_DATA:
            if not isinstance(employee, dict):
                raise ValueError("Each employee_add entry must be an object")

            missing_fields = [
                field for field in required_fields if field not in employee
            ]
            if missing_fields:
                raise ValueError(
                    "Each employee_add entry must include: "
                    + ", ".join(missing_fields)
                )

            photo_way = employee.get("employeePhotoWay")
            if photo_way not in (None, "path", "base"):
                raise ValueError(
                    "employeePhotoWay must be 'path' or 'base'"
                )
            if photo_way == "base" and len(EMPLOYEE_ADD_DATA) > 1:
                raise ValueError(
                    "Base64 employee photos support one person per request"
                )

        data = EMPLOYEE_ADD_DATA
    elif request_type == "employee_update":
        data = EMPLOYEE_UPDATE_DATA
    elif request_type == "specificDataUpdate":
        data = SPECIFIC_DATA_UPDATE_DATA
    elif request_type == "setAccessSettings":
        data = ACCESS_SETTINGS_DATA
    elif request_type == "employee_delete":
        if DELETE_ALL_EMPLOYEES:
            return {
                "type": request_type,
                "log_id": log_id,
                "empty": 1,
            }

        if not EMPLOYEES_TO_DELETE:
            raise ValueError("EMPLOYEES_TO_DELETE must not be empty")
        if any("employeeId" not in employee for employee in EMPLOYEES_TO_DELETE):
            raise ValueError(
                "Each selected employee must include an employeeId"
            )

        return {
            "type": request_type,
            "log_id": log_id,
            "empty": 0,
            "data": [employee["employeeId"] for employee in EMPLOYEES_TO_DELETE],
            "data2": EMPLOYEES_TO_DELETE,
        }
    elif request_type == "empty":
        return {
            "type": request_type,
            "log_id": log_id,
            "data": {},
        }
    elif request_type == "reboot":
        return {
            "type": request_type,
            "log_id": log_id,
            "data": {},
        }
    elif request_type in ("synchronousOne", "employee_get_one"):
        data = SINGLE_EMPLOYEE_QUERY_DATA
        request_type = "synchronousOne"
    elif request_type in ("synchronous", "employee_get"):
        data = ALL_EMPLOYEES_QUERY_DATA
        request_type = "synchronous"
    else:
        raise ValueError(
            "Unsupported REQUEST_TYPE. Use employee_add, employee_update, "
            "specificDataUpdate, setAccessSettings, employee_delete, empty, reboot, "
            "synchronousOne, employee_get_one, synchronous, or employee_get"
        )

    return {
        "type": request_type,
        "log_id": log_id,
        "data": data,
    }

# ================= MQTT CALLBACKS =================

def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print("[MQTT] Connected successfully")

        # Subscribe to command results and employee query responses.
        for topic in (RESULT_TOPIC, INFO_TOPIC):
            client.subscribe(topic, qos=1)
            print(f"[MQTT] Subscribed: {topic}")

    else:
        print(f"[MQTT] Connection failed: {reason_code}")


def on_message(client, userdata, msg):
    print("\n========== DEVICE RESPONSE ==========")
    print(f"Topic: {msg.topic}")

    try:
        response = json.loads(msg.payload.decode())
        print(json.dumps(response, indent=4))
        if isinstance(response, dict):
            if (
                response.get("type") == "event"
                and "code" not in response
            ):
                acknowledgement = {
                    "type": "event",
                    "code": 200,
                    "msg": "ok",
                }
                ack_message = json.dumps(acknowledgement)
                result = client.publish(
                    RESULT_DEVICE_TOPIC,
                    ack_message,
                    qos=1,
                )
                result.wait_for_publish()
                print("\n========== EVENT ACKNOWLEDGEMENT ==========")
                print(f"Topic: {RESULT_DEVICE_TOPIC}")
                print(json.dumps(acknowledgement, indent=4))
                print("==========================================\n")
            elif response.get("type") == "setAccessSettings":
                SET_ACCESS_RESPONSE_RECEIVED.set()
            elif response.get("type") == "synchPersonOne":
                QUERY_RESPONSE_RECEIVED.set()
            elif response.get("type") == "synchronous":
                if response.get("code") not in (None, 200):
                    QUERY_RESPONSE_RECEIVED.set()
                else:
                    total = response.get("total")
                    offset = response.get("offset")
                    people = response.get("synchInfo")
                    if (
                        isinstance(total, int)
                        and isinstance(offset, int)
                        and isinstance(people, list)
                        and offset + len(people) >= total
                    ):
                        QUERY_RESPONSE_RECEIVED.set()

    except json.JSONDecodeError:
        print(msg.payload.decode())

    print("=====================================\n")


def on_publish(client, userdata, mid, reason_code, properties):
    print(f"[MQTT] Message published (MID: {mid})")


# ================= MAIN =================

def main():

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=CLIENT_ID,
        protocol=mqtt.MQTTv311
    )

    client.username_pw_set(USERNAME, PASSWORD)

    client.on_connect = on_connect
    client.on_message = on_message
    client.on_publish = on_publish

    print(f"[MQTT] Connecting to {BROKER}:{PORT}")

    client.connect(BROKER, PORT, keepalive=60)

    # Start MQTT background loop
    client.loop_start()

    try:
        # Wait for connection and subscription
        time.sleep(2)

        # Generate unique log ID
        log_id = uuid.uuid4().hex
        payload = build_payload(REQUEST_TYPE, log_id)

        message = json.dumps(payload)

        print("\n========== SENDING COMMAND ==========")
        print(f"Topic: {ORDER_TOPIC}")
        print(json.dumps(payload, indent=4))

        # Publish command
        result = client.publish(
            ORDER_TOPIC,
            message,
            qos=1
        )

        result.wait_for_publish()

        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            print("\n[MQTT] Command sent successfully")
        else:
            print(f"\n[MQTT] Publish failed: {result.rc}")

        # Wait for all query batches, or retain the existing response window
        # for update and deletion commands.
        if REQUEST_TYPE in (
            "synchronousOne",
            "employee_get_one",
            "synchronous",
            "employee_get",
        ):
            print("\nWaiting for employee query response...")
            if not QUERY_RESPONSE_RECEIVED.wait(
                timeout=QUERY_RESPONSE_TIMEOUT_SECONDS
            ):
                print("[MQTT] Timed out waiting for employee query response")
        elif REQUEST_TYPE == "setAccessSettings":
            print("\nWaiting for setAccessSettings response...")
            if not SET_ACCESS_RESPONSE_RECEIVED.wait(
                timeout=SET_ACCESS_RESPONSE_TIMEOUT_SECONDS
            ):
                print(
                    "[MQTT] Timed out waiting for "
                    "setAccessSettings response"
                )
        else:
            print("\nWaiting for device response...")
            time.sleep(15)

    except KeyboardInterrupt:
        print("\nStopping MQTT client...")

    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
