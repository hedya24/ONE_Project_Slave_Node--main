import jwt
from flask import Flask, request, jsonify
import time
import threading
import logging
import os
from datetime import datetime, timedelta
import requests
from celery import Celery, chain
import redis
from redis.sentinel import Sentinel
import uuid
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from functools import wraps
from jwt import PyJWTError
from kubernetes import client, config
try:
    config.load_kube_config()
except config.config_exception.ConfigException:
    config.load_incluster_config()
apps_v1 = client.AppsV1Api()
autoscaling_v2 = client.AutoscalingV2Api()
pod_ip = os.getenv("MY_POD_IP")
my_host = os.getenv("MY_HOST")
camera_node_ip = os.getenv("CAMERA_NODE_IP")
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)
MASTER_NODE_PORT = 80
MASTER_NODE_SERVICE_NAME = os.getenv("MASTER_NODE_SERVICE_NAME")
app_label = os.getenv("APP_LABEL")

def make_celery(app):
    sentinel = Sentinel([(f'{os.getenv("REDIS_POD_SERVICE")}', 26379)], socket_timeout=0.1)
    redis_master = sentinel.master_for('mymaster', socket_timeout=0.1)

    # Get host and port from redis_master connection
    connection = redis_master.connection_pool.get_connection('')
    redis_host = connection.host
    redis_port = connection.port

    celery = Celery(
        app.import_name,
        broker=f'redis://{redis_host}:{redis_port}/0',
        backend=f'redis://{redis_host}:{redis_port}/0'
    )

    celery.conf.update(app.config)
    celery.conf.update(
        task_serializer='json',
        accept_content=['json'],
        result_serializer='json',
        timezone='UTC',
        enable_utc=True,
    )

    class ContextTask(celery.Task):
        def __call__(self, *args, **kwargs):
            with app.app_context():
                return self.run(*args, **kwargs)

    celery.Task = ContextTask
    return celery


app = Flask(__name__)
celery = make_celery(app)

# Sentinel and Redis client setup
sentinel = Sentinel([(f'{os.getenv("REDIS_POD_SERVICE")}', 26379)], socket_timeout=0.1)
redis_master = sentinel.master_for('mymaster', socket_timeout=0.1)

# Extract connection details safely
connection = redis_master.connection_pool.get_connection('')
redis_host = connection.host
redis_port = connection.port

redis_client = redis.Redis(host=redis_host, port=redis_port, db=0, decode_responses=True)

limiter = Limiter(
    app=app,
    key_func=get_remote_address,
    storage_uri=f'redis://{redis_host}:{redis_port}/0',
    default_limits=["500 per minute"]
)

# ============ JWT setup =====================


def token_required(f):
    @wraps(f)
    def decorated(*args, **kwargs):
        # Skip token check for debug endpoints
        if request.endpoint in ['node_status', 'debug_redis']:
            return f(*args, **kwargs)

        auth_header = request.headers.get('Authorization')
        if not auth_header or not auth_header.startswith('Bearer '):
            return jsonify({"error": "Missing or invalid Authorization header"}), 401

        token = auth_header.split()[1]
        try:
            # Verify token was issued by master for this node
            jwt.decode(
                token,
                os.getenv('JWT_PUBLIC_KEY'),
                algorithms=['RS256'],
                audience=my_host,
                issuer='traffic-master-node'
            )
        except PyJWTError as e:
            logger.warning(f"Invalid token from {request.remote_addr}: {str(e)}")
            return jsonify({"error": "Invalid or expired token"}), 401
        return f(*args, **kwargs)
    return decorated


@app.route("/auth/camera/rene   w", methods=["POST"])
@token_required
@limiter.limit("3 per minute")
def handle_token_renewal():
    try:
        auth_header = request.headers.get("Authorization", "")
        token = auth_header.split(" ")[1]
        request_data = {"audience": my_host}
        master_url = f"http://{MASTER_NODE_SERVICE_NAME}:{MASTER_NODE_PORT}/auth/camera/sync-renew"
        response = requests.post(
            master_url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=5,
            verify=False,
            json=request_data
        )
        return jsonify(response.json()), response.status_code

    except Exception as e:
        logger.error(f"Token renewal failed: {str(e)}")
        return jsonify({"error": "Token renewal service unavailable"}), 503










# ============================================
@app.errorhandler(429)
def ratelimit_handler(e):
    return jsonify({
        "error": "rate_limit_exceeded",
        "message": f"Too many requests. Try again in {e.description.split(' ')[-2]} seconds"
    }), 429


def update_task(task_id, status):
    redis_client.hset(f"reid_tasks:{task_id}", mapping=status)


@celery.task(name='tasks.cleanup_expired_tasks', bind=True)
def cleanup_expired_tasks(self):
    current_time = time.time()
    for key in redis_client.keys("listening_tasks:*"):
        task_data = redis_client.hgetall(key)
        if current_time - float(task_data.get("start_time", 0)) > 1200:
            redis_client.delete(key)
            logger.warning(f"Task {key} removed.")


@celery.task(name='tasks.process_wait_for_response', bind=True)
def process_wait_for_response(self, task_id, source_ip):
    task_key = f"listening_tasks:{task_id}"
    if not redis_client.exists(task_key):
        return {"error": "Task not found"}
    redis_client.hset(task_key, "status", "response_received")
    positive_results_url = f"http://{source_ip}:80/Positive_results_receiver"
    try:
        requests.post(positive_results_url, json={"task_id": task_id, "response_time": time.time(), "nearby_node_ip": pod_ip}, timeout=5, verify=False)
        return {"message": "Tracking response processed"}
    except requests.exceptions.RequestException as e:
        return {"error": f"Failed {source_ip}: {e}"}


@app.route("/wait_for_response", methods=["POST"])
@token_required
@limiter.limit("200 per minute")
def wait_for_response():
    data = request.get_json()
    required_fields = ["task_id"]
    if not all(field in data for field in required_fields):
        return jsonify({"error": "Missing field"}), 400
    task_id = data.get("task_id")
    task_key = f"listening_tasks:{task_id}"

    if not redis_client.exists(task_key):
        return jsonify({"error": "Task not found"}), 404

    source_ip = redis_client.hget(task_key, "source_ip")
    process_wait_for_response.delay(task_id, source_ip)
    return jsonify({"message": "Tracking response received", "task_id": task_id}), 200


@celery.task(name='tasks.start_tracking_task', bind=True)
def start_tracking_task(self, source_ip, vehicle_brand, vehicle_model, vehicle_color, task_id):
    current_mode = mode_timer.get_current_mode()
    if current_mode != "VRI":
        switch_to_vri_mode()
        mode_timer.start_vri_timer(duration=180)
    else:
        mode_timer.start_vri_timer(duration=180)
    time.sleep(10)
    camera_api_url = f"http://{app_label}-vri-service:5000/run_reid"
    tracking_data = {
        "vehicle_brand": vehicle_brand,
        "vehicle_model": vehicle_model,
        "vehicle_color": vehicle_color,
        "task_id": task_id
    }
    try:
        response = requests.post(camera_api_url, json=tracking_data, timeout=5, verify=False)
        response.raise_for_status()
        redis_client.hset(f"listening_tasks:{task_id}", mapping={
            "status": "waiting",
            "source_ip": source_ip,
            "start_time": time.time(),
            "vehicle_brand": vehicle_brand,
            "vehicle_model": vehicle_model,
            "vehicle_color": vehicle_color
        })
    except requests.exceptions.RequestException as e:
        logger.error(f"Failed task {task_id} at {camera_node_ip}: {e}")


@app.route("/Listen_for_trucking_operations", methods=["POST"])
def listen_for_trucking_operations():
    data = request.get_json()
    task_id = data["task_id"]
    start_tracking_task.delay(data["source_ip"], data["vehicle_brand"], data["vehicle_model"], data["vehicle_color"], task_id)
    return jsonify({"message": "Tracking sent to Camera Node", "task_id": task_id}), 200


@celery.task(name='tasks.get_nearby_nodes', bind=True)
def get_nearby_nodes(self, source_ip):
    api_url = f"http://{MASTER_NODE_SERVICE_NAME}:{MASTER_NODE_PORT}/nodes_in_radius"
    try:
        if not source_ip:
            source_ip = pod_ip
        request_data = {"ip_address": source_ip}
        response = requests.post(api_url, json=request_data, timeout=5, verify=False)
        response_data = response.json()
        if response.status_code == 200:
            return response_data
        else:
            print(f"Error: {response.status_code}, {response_data}")
    except Exception as e:
        print(f"Failed : {e}")
        return None


@celery.task(name='tasks.send_alert_to_nearby_nodes', bind=True)
def send_alert_to_nearby_nodes(self, nearby_nodes_data, vehicle_brand, vehicle_model, vehicle_color, task_id):
    nearby_nodes = nearby_nodes_data.get('ip_addresses', [])
    if not nearby_nodes:
        logger.warning(f"No nearby nodes found for {task_id}")
        return
    if not pod_ip:
        raise ValueError("Node IP error")
    for node_ip in nearby_nodes:
        api_url = f"http://{node_ip}:80/Listen_for_trucking_operations"
        alert_data = {
            "source_ip": pod_ip,
            "vehicle_brand": vehicle_brand,
            "vehicle_model": vehicle_model,
            "vehicle_color": vehicle_color,
            "task_id": task_id
        }
        try:
            response = requests.post(api_url, json=alert_data, timeout=5, verify=False)
            if response.status_code == 200:
                logger.info(f"Alert sent {node_ip}")
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed {node_ip}: {e}")


@celery.task(name='tasks.process_reid_request', bind=True)
def process_reid_request(self, task_id, source_ip, vehicle_brand, vehicle_model, vehicle_color, revived="False"):
    try:
        task_key = f"reid_tasks:{task_id}"
        if revived == "False":
            redis_client.hset(task_key, mapping={
                "status": "not found",
                "nearby_node_ip": "vehicule not found",
                "finding_node_position_latitude": "vehicule not found",
                "finding_node_position_longitude": "vehicule not found",
                "vehicle_brand": vehicle_brand,
                "vehicle_model": vehicle_model,
                "vehicle_color": vehicle_color,
                "source_ip": source_ip,
                "original_node_ip": source_ip,
                "time": time.time(),
            })
        chain(
            get_nearby_nodes.s(source_ip),
            send_alert_to_nearby_nodes.s(vehicle_brand, vehicle_model, vehicle_color, task_id)
        ).delay()
    except Exception as e:
        logger.error(f"Error process_reid_request: {e}")


@app.route("/reid_request", methods=["POST"])
@limiter.limit("200 per minute")
def receive_reid_request():
    try:
        data = request.get_json()
        required_fields = ["vehicle_brand", "vehicle_model", "vehicle_color"]
        if not all(field in data for field in required_fields):
            return jsonify({"error": "Missing required fields"}), 400
        source_ip = data.get("source_ip", pod_ip)
        vehicle_brand = data["vehicle_brand"]
        vehicle_model = data["vehicle_model"]
        vehicle_color = data["vehicle_color"]
        task_id = f"{time.time()}_{uuid.uuid4().hex}_{source_ip}"
        process_reid_request.delay(task_id, source_ip, vehicle_brand, vehicle_model, vehicle_color)
        return jsonify({"message": "ReID request received", "task_id": task_id}), 202
    except Exception as e:
        logger.error(f"Error: {e}")
        return jsonify({"error": "Server Error"}), 500


def cleanup_reid_expired_tasks():
    while True:
        cleanup_expired_tasks.delay()
        current_time = time.time()
        for key in redis_client.scan_iter("reid_tasks:*"):
            task_data = redis_client.hgetall(key)
            if task_data.get("status") == "not found" and (current_time - float(task_data.get("time", 0)) > 200):
                redis_client.hset(key, "status", "killed")
                tracking_report_data = {
                    "task_id": key.replace("reid_tasks:", ""),
                    "original_node_ip": task_data.get("source_ip"),
                    "last_found_node_ip": task_data.get("nearby_node_ip"),
                    "latitude": task_data.get("finding_node_position_latitude"),
                    "longitude": task_data.get("finding_node_position_longitude"),
                    "vehicle_brand": task_data.get("vehicle_brand"),
                    "vehicle_model": task_data.get("vehicle_model"),
                    "vehicle_color": task_data.get("vehicle_color"),
                    "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
                }
                report_tracking_task.delay(tracking_report_data)
                redis_client.delete(key)
            elif task_data.get("status") == "found" and (current_time - float(task_data.get("time", 0)) > 200):
                redis_client.hset(key, "status", "not found")
                redis_client.hset(key, "time", str(current_time))
                process_reid_request.delay(
                    key.replace("reid_tasks:", ""),
                    task_data["nearby_node_ip"],
                    task_data["vehicle_brand"],
                    task_data["vehicle_model"],
                    task_data["vehicle_color"],
                    "True"
                )
        time.sleep(10)


cleanup_thread = threading.Thread(target=cleanup_reid_expired_tasks, daemon=True)
cleanup_thread.start()


@celery.task(name='tasks.process_positive_result', bind=True)
def process_positive_result(self, task_id, nearby_node_ip):
    try:
        task_key = f"reid_tasks:{task_id}"
        if not redis_client.exists(task_key):
            raise ValueError("Task doesn't exist")
        task_data = redis_client.hgetall(task_key)
        if task_data.get("status") == "killed":
            raise ValueError("Task expired")
        existing_nearby_ip = task_data.get("nearby_node_ip")
        if existing_nearby_ip == nearby_node_ip:
            tracking_report_data = {
                "task_id": task_id,
                "original_node_ip": task_data.get("source_ip"),
                "last_found_node_ip": existing_nearby_ip,
                "latitude": task_data.get("finding_node_position_latitude"),
                "longitude": task_data.get("finding_node_position_longitude"),
                "vehicle_brand": task_data.get("vehicle_brand"),
                "vehicle_model": task_data.get("vehicle_model"),
                "vehicle_color": task_data.get("vehicle_color"),
                "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
            }
            report_tracking_task.delay(tracking_report_data)
            redis_client.delete(task_key)
            return
        response_time = time.time()
        redis_client.hset(task_key, mapping={
            "nearby_node_ip": nearby_node_ip,
            "response_time": response_time,
            "status": "found"
        })
        api_url = f"http://{MASTER_NODE_SERVICE_NAME}:{MASTER_NODE_PORT}/give_ip_get_position"
        request_data = {"ip_address": nearby_node_ip}
        response = requests.post(api_url, json=request_data, timeout=5, verify=False)
        response_data = response.json()
        redis_client.hset(task_key, mapping={
            "finding_node_position_latitude": response_data.get("lat"),
            "finding_node_position_longitude": response_data.get("long")
        })
    except Exception as e:
        logger.error(f"Error in process_positive_result: {e}")


@app.route("/Positive_results_receiver", methods=["POST"])
@limiter.limit("800 per minute")
def positive_results_receiver():
    try:
        data = request.get_json()
        required_fields = ["task_id", "nearby_node_ip"]
        if not all(field in data for field in required_fields):
            return jsonify({"error": "Missing required field"}), 400
        task_id = data["task_id"]
        nearby_node_ip = data["nearby_node_ip"]
        process_positive_result.delay(task_id, nearby_node_ip)
        return jsonify({"message": "finding operation", "task_id": task_id}), 200
    except Exception as e:
        logger.error(f"Error : {e}")
        return jsonify({"error": "Server Error"}), 500


@app.route("/reid_status", methods=["POST"]) #later decision to keep or remove
def check_reid_status():
    request_data = request.get_json()
    task_id = request_data.get("task_id")
    task_data = redis_client.hgetall(f"reid_tasks:{task_id}")
    if not task_data:
        return jsonify({"error": "Task not found"}), 404
    return jsonify(task_data)


@celery.task(name='tasks.report_anomaly_task', bind=True)
def report_anomaly_task(self, anomaly_data):
    try:
        master_api_url = f"http://{MASTER_NODE_SERVICE_NAME}:{MASTER_NODE_PORT}/save_anomaly"
        response = requests.post(master_api_url, json=anomaly_data, timeout=5, verify=False)
        if response.status_code == 200:
            logging.info(f"Anomaly saved: {anomaly_data}")
        else:
            logging.error(f"Failed : {response.text}")
    except Exception as e:
        logging.error(f"Error: {str(e)}")


@app.route("/report_anomaly", methods=["POST"])
@token_required
@limiter.limit("500 per minute")
def report_anomaly():
    try:
        anomaly_data = request.get_json()
        required_fields = ["slave_node_ip", "anomaly_type", "timestamp", "vehicle_brand", "vehicle_model", "vehicle_color"]
        if not all(field in anomaly_data for field in required_fields):
            return jsonify({"error": "Missing field"}), 400
        report_anomaly_task.delay(anomaly_data)
        return jsonify({"message": "Anomaly logging running"}), 200
    except Exception as e:
        return jsonify({"error": f"Server Error: {str(e)}"}), 500


@celery.task(name='tasks.report_tracking_task', bind=True)
def report_tracking_task(self, tracking_data):
    try:
        master_api_url = f"http://{MASTER_NODE_SERVICE_NAME}:{MASTER_NODE_PORT}/save_tracking"
        requests.post(master_api_url, json=tracking_data, timeout=5, verify=False)
    except Exception as e:
        logging.error(f"Error : {str(e)}")


@app.route("/report_tracking", methods=["POST"])  # no usage for now
def report_tracking():
    try:
        tracking_data = request.get_json()
        required_fields = [
            "task_id",
            "original_node_ip",
            "last_found_node_ip",
            "latitude",
            "longitude",
            "vehicle_brand",
            "vehicle_model",
            "vehicle_color",
            "timestamp"
        ]
        if not all(field in tracking_data for field in required_fields):
            return jsonify({"error": "Missing field"}), 400
        report_tracking_task.delay(tracking_data)
        return jsonify({"message": "Tracking logging started"}), 200
    except Exception as e:
        return jsonify({"error": f"Server Error: {str(e)}"}), 500


@app.route("/reid_tasks_summary", methods=["GET"]) #temporary for production
def reid_tasks_summary():
    tasks = []
    for key in redis_client.scan_iter("reid_tasks:*"):
        data = redis_client.hgetall(key)
        tasks.append({
            "task_id": key.replace("reid_tasks:", ""),
            "status": data.get("status"),
            "vehicle": {
                "brand": data.get("vehicle_brand"),
                "model": data.get("vehicle_model"),
                "color": data.get("vehicle_color")
            },
            "source_ip": data.get("source_ip"),
            "timestamp": data.get("time")
        })
    return jsonify(tasks)


@app.route("/listening_tasks_summary", methods=["GET"])  # Temporary for production
def listening_tasks_summary():
    tasks = []
    for key in redis_client.scan_iter("listening_tasks:*"):
        data = redis_client.hgetall(key)
        tasks.append({
            "task_id": key.replace("listening_tasks:", ""),
            "vehicle": {
                "brand": data.get("vehicle_brand"),
                "model": data.get("vehicle_model"),
                "color": data.get("vehicle_color")
            },
            "source_ip": data.get("source_ip"),
            "timestamp": data.get("start_time")
        })
    return jsonify(tasks)


@app.route("/status", methods=["GET"]) #temporary for production
def node_status():
    return jsonify({
        "pod_ip": pod_ip,
        "camera_node_ip": camera_node_ip,
        "redis_task_keys": len(list(redis_client.scan_iter("listening_tasks:*"))),
        "reid_tasks": len(list(redis_client.scan_iter("reid_tasks:*"))),
        "timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    })


@app.route("/debug_redis") #temporary for production
def debug_redis():
    try:
        redis_client.ping()
        return jsonify({
            "status": "connected",
            "host": redis_client.connection_pool.connection_kwargs['host'],
            "test_write": redis_client.set("test_key", "test_value", ex=10),
            "test_read": redis_client.get("test_key")
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500


#################### AZURE CLUSTERS MANAGEMENT PART #######################


def switch_to_vri_mode():
    hpa_vri = {
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": f"{app_label}-vri-hpa"},
        "spec": {
            "scaleTargetRef": {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "name": f"{app_label}-vri"
            },
            "minReplicas": 1,
            "maxReplicas": 5,
            "metrics": [{
                "type": "Resource",
                "resource": {
                    "name": "memory",
                    "target": {"type": "Utilization", "averageUtilization": 70}
                }
            }]
        }
    }
    try:
        # 1. Scale AD Deployment to 0 (disable AD)
        apps_v1.patch_namespaced_deployment_scale(
            name=f"{app_label}-ad",
            namespace="default",
            body={"spec": {"replicas": 0}}
        )

        # 2. Scale VRI Deployment to 1 (enable VRI)
        apps_v1.patch_namespaced_deployment_scale(
            name=f"{app_label}-vri",
            namespace="default",
            body={"spec": {"replicas": 1}}
        )

        # 3. Delete AD HPA (inactive mode)
        try:
            autoscaling_v2.delete_namespaced_horizontal_pod_autoscaler(
                name=f"{app_label}-ad-hpa",
                namespace="default"
            )
            print("Deleted AD HPA")
        except client.ApiException as e:
            if e.status != 404:  # Only warn if it's not a "not found" error
                print(f"Warning: Could not delete AD HPA: {e}")

        # 4. Create VRI HPA if it doesn't exist (active mode)
        try:
            # Check if VRI HPA exists
            autoscaling_v2.read_namespaced_horizontal_pod_autoscaler(
                name=f"{app_label}-vri-hpa",
                namespace="default"
            )
            print("VRI HPA already exists")
        except client.ApiException as e:
            if e.status == 404:
                # Create VRI HPA
                autoscaling_v2.create_namespaced_horizontal_pod_autoscaler(
                    namespace="default",
                    body=hpa_vri
                )
                print("Created VRI HPA")
            else:
                print(f"Warning: Could not check VRI HPA: {e}")

        print("Successfully switched to VRI mode: AD stopped, VRI active with HPA")
        return True

    except client.ApiException as e:
        print(f"Error switching to VRI mode: {e}")
        return False


def switch_to_ad_mode():
    hpa_ad = {
        "apiVersion": "autoscaling/v2",
        "kind": "HorizontalPodAutoscaler",
        "metadata": {"name": f"{app_label}-ad-hpa"},
        "spec": {
            "scaleTargetRef": {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "name": f"{app_label}-ad"
            },
            "minReplicas": 1,
            "maxReplicas": 5,
            "metrics": [{
                "type": "Resource",
                "resource": {
                    "name": "cpu",
                    "target": {"type": "Utilization", "averageUtilization": 70}
                }
            }]
        }
    }
    try:
        # 1. Scale VRI Deployment to 0 (disable VRI)
        apps_v1.patch_namespaced_deployment_scale(
            name=f"{app_label}-vri",
            namespace="default",
            body={"spec": {"replicas": 0}}
        )

        # 2. Scale AD Deployment to 1 (enable AD)
        apps_v1.patch_namespaced_deployment_scale(
            name=f"{app_label}-ad",
            namespace="default",
            body={"spec": {"replicas": 1}}
        )

        # 3. Delete VRI HPA (inactive mode)
        try:
            autoscaling_v2.delete_namespaced_horizontal_pod_autoscaler(
                name=f"{app_label}-vri-hpa",
                namespace="default"
            )
            print("Deleted VRI HPA")
        except client.ApiException as e:
            if e.status != 404:
                print(f"Warning: Could not delete VRI HPA: {e}")

        # 4. Create AD HPA if it doesn't exist (active mode)
        try:
            autoscaling_v2.read_namespaced_horizontal_pod_autoscaler(
                name=f"{app_label}-ad-hpa",
                namespace="default"
            )
            print("AD HPA already exists")
        except client.ApiException as e:
            if e.status == 404:
                autoscaling_v2.create_namespaced_horizontal_pod_autoscaler(
                    namespace="default",
                    body=hpa_ad
                )
                print("Created AD HPA")
            else:
                print(f"Warning: Could not check AD HPA: {e}")

        print("Successfully switched to AD mode: VRI stopped, AD active with HPA")
        return True

    except client.ApiException as e:
        print(f"Error switching to AD mode: {e}")
        return False


class RedisModeTimer:
    def __init__(self, redis_client):
        self.redis = redis_client
        self.lock = threading.Lock()
        self.timer_thread = None
        self.STATE_KEY = "cluster:mode_state"
        self.TIMER_KEY = "cluster:vri_timer"
        if not self.redis.exists(self.STATE_KEY):
            self._set_mode("AD")

    def _set_mode(self, mode):
        self.redis.set(self.STATE_KEY, mode)

    def start_vri_timer(self, duration=180):
        with self.lock:
            self._set_mode("VRI")

            expire_at = datetime.now() + timedelta(seconds=duration)
            self.redis.set(self.TIMER_KEY, expire_at.isoformat())

            if self.timer_thread and self.timer_thread.is_alive():
                self.timer_thread.cancel()

            self.timer_thread = threading.Timer(duration, self._switch_to_ad)
            self.timer_thread.start()

            print(f"VRI mode activated for {duration}s")

    def cancel_timer(self):
        with self.lock:
            if self.timer_thread and self.timer_thread.is_alive():
                self.timer_thread.cancel()
            self.redis.delete(self.TIMER_KEY)
            print("VRI timer cancelled")

    def _switch_to_ad(self):
        with self.lock:
            if self.get_current_mode() == "VRI":
                switch_to_ad_mode()
                self._set_mode("AD")
                self.redis.delete(self.TIMER_KEY)

    def get_current_mode(self):
        mode = self.redis.get(self.STATE_KEY)
        if mode is None:
            return "AD"

        # Handle both bytes and string responses from Redis
        if isinstance(mode, bytes):
            return mode.decode() or "AD"
        else:
            return mode or "AD"

    def get_remaining_time(self):
        timer = self.redis.get(self.TIMER_KEY)
        if not timer:
            return 0


        if isinstance(timer, bytes):
            timer_str = timer.decode()
        else:
            timer_str = timer

        expire_at = datetime.fromisoformat(timer_str)
        remaining = (expire_at - datetime.now()).total_seconds()
        return max(0, int(remaining))

    def check_expired_timers(self):
        if self.get_current_mode() == "VRI" and not self.redis.exists(self.TIMER_KEY):
            print("Found orphaned VRI mode - switching to AD")
            self._switch_to_ad()

mode_timer = RedisModeTimer(redis_client)

if __name__ == "__main__":
    app.run(debug=False)