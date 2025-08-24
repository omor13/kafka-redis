from flask import Flask, request, jsonify, send_from_directory
from flask_cors import CORS
from kafka import KafkaProducer, KafkaConsumer
from kafka.admin import KafkaAdminClient, NewTopic
import redis
import json
import threading
import time
import uuid
from datetime import datetime
import logging
import os

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_SERVERS', 'localhost:9092')
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = int(os.getenv('REDIS_PORT', 6379))
REDIS_DB = int(os.getenv('REDIS_DB', 0))

class ECommerceBackend:
    def __init__(self):
        self.kafka_producer = None
        self.redis_client = None
        self.consumers = {}
        self.metrics = {
            'total_sales': 0,
            'active_users': 0,
            'orders_per_minute': 0,
            'conversion_rate': 0
        }
        self.initialize_services()
        self.create_kafka_topics()
        self.start_consumers()
    
    def initialize_services(self):
        try:
            # Initialize Kafka Producer
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                retries=3,
                acks='all'
            )
            logger.info("✅ Kafka Producer initialized")
            
            # Initialize Redis Client
            self.redis_client = redis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                db=REDIS_DB,
                decode_responses=True
            )
            
            # Test Redis connection
            self.redis_client.ping()
            logger.info("✅ Redis Client connected")
            
            # Initialize Redis data structures
            self.initialize_redis_data()
            
        except Exception as e:
            logger.error(f"❌ Error initializing services: {e}")
            raise
    
    def create_kafka_topics(self):
        try:
            admin_client = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id='ecommerce_admin'
            )
            
            topics = [
                NewTopic(name='transactions', num_partitions=3, replication_factor=1),
                NewTopic(name='user-activity', num_partitions=3, replication_factor=1),
                NewTopic(name='inventory-updates', num_partitions=2, replication_factor=1),
                NewTopic(name='pricing-events', num_partitions=2, replication_factor=1),
                NewTopic(name='fraud-alerts', num_partitions=1, replication_factor=1)
            ]
            
            try:
                admin_client.create_topics(topics)
                logger.info("✅ Kafka topics created")
            except Exception as e:
                if "TopicExistsError" in str(e):
                    logger.info("ℹ️ Kafka topics already exist")
                else:
                    logger.error(f"Error creating topics: {e}")
                    
        except Exception as e:
            logger.error(f"❌ Error with Kafka admin: {e}")
    
    def initialize_redis_data(self):
        # Initialize product data in Redis
        products = [
            {'id': 'prod_001', 'name': 'MacBook Pro M3', 'price': 2499.00, 'stock': 50, 'popularity': 100},
            {'id': 'prod_002', 'name': 'iPhone 15 Pro', 'price': 1199.00, 'stock': 75, 'popularity': 150},
            {'id': 'prod_003', 'name': 'iPad Air', 'price': 599.00, 'stock': 30, 'popularity': 80},
            {'id': 'prod_004', 'name': 'AirPods Pro', 'price': 249.00, 'stock': 100, 'popularity': 200},
            {'id': 'prod_005', 'name': 'Apple Watch Ultra', 'price': 799.00, 'stock': 25, 'popularity': 60}
        ]
        
        for product in products:
            # Store product data as hash
            self.redis_client.hset(f"product:{product['id']}", mapping=product)
            # Initialize stock counter
            self.redis_client.set(f"stock:{product['id']}", product['stock'])
            # Initialize popularity score
            self.redis_client.zadd("trending_products", {product['id']: product['popularity']})
        
        # Initialize metrics
        for key, value in self.metrics.items():
            self.redis_client.set(f"metrics:{key}", value)
        
        logger.info("✅ Redis data initialized")
    
    def publish_event(self, topic, event_data, key=None):
        try:
            future = self.kafka_producer.send(topic, value=event_data, key=key)
            self.kafka_producer.flush()
            logger.info(f"📤 Published to {topic}: {event_data.get('event_type', 'unknown')}")
            return True
        except Exception as e:
            logger.error(f"❌ Error publishing to {topic}: {e}")
            return False
    
    def start_consumers(self):
        # Start consumer threads
        consumers_config = [
            ('transactions', self.process_transaction),
            ('user-activity', self.process_user_activity),
            ('inventory-updates', self.process_inventory_update),
            ('pricing-events', self.process_pricing_event),
            ('fraud-alerts', self.process_fraud_alert)
        ]
        
        for topic, processor in consumers_config:
            thread = threading.Thread(
                target=self.consume_messages,
                args=(topic, processor),
                daemon=True
            )
            thread.start()
            logger.info(f"🔄 Started consumer for {topic}")
    
    def consume_messages(self, topic, processor):
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=f'ecommerce_{topic}',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='latest',
                enable_auto_commit=True
            )
            
            for message in consumer:
                try:
                    processor(message.value)
                except Exception as e:
                    logger.error(f"❌ Error processing {topic} message: {e}")
                    
        except Exception as e:
            logger.error(f"❌ Consumer error for {topic}: {e}")
    
    def process_transaction(self, transaction_data):
        logger.info(f"💳 Processing transaction: {transaction_data['event_id']}")
        
        # Update Redis metrics
        pipeline = self.redis_client.pipeline()
        
        # Update total sales
        pipeline.incrbyfloat("metrics:total_sales", transaction_data['amount'])
        
        # Update orders per minute
        pipeline.incr("metrics:orders_per_minute")
        
        # Update product popularity
        for product in transaction_data.get('products', []):
            pipeline.zincrby("trending_products", product['quantity'] * 10, product['product_id'])
            # Decrease stock
            pipeline.decr(f"stock:{product['product_id']}", product['quantity'])
        
        pipeline.execute()
        
        # Check for fraud
        self.check_fraud(transaction_data)
    
    def process_user_activity(self, activity_data):
        logger.info(f"👤 Processing user activity: {activity_data['event_type']}")
        
        if activity_data['event_type'] == 'product_view':
            # Increment product popularity
            self.redis_client.zincrby("trending_products", 1, activity_data['product_id'])
        
        # Update active users (using HyperLogLog for unique counting)
        self.redis_client.pfadd("active_users", activity_data['user_id'])
        
        # Store recent activity
        activity_key = f"activity:{datetime.now().strftime('%Y%m%d%H%M')}"
        self.redis_client.lpush(activity_key, json.dumps(activity_data))
        self.redis_client.expire(activity_key, 3600)  # Expire after 1 hour
    
    def process_inventory_update(self, inventory_data):
        logger.info(f"📦 Processing inventory update: {inventory_data['product_id']}")
        
        # Update stock in Redis
        self.redis_client.set(f"stock:{inventory_data['product_id']}", inventory_data['current_stock'])
        
        # Check for low stock alert
        if inventory_data['current_stock'] < 10:
            alert_data = {
                'event_type': 'low_stock',
                'product_id': inventory_data['product_id'],
                'current_stock': inventory_data['current_stock'],
                'timestamp': datetime.now().isoformat()
            }
            self.publish_event('fraud-alerts', alert_data)  # Reusing fraud-alerts topic for alerts
    
    def process_pricing_event(self, pricing_data):
        logger.info(f"💰 Processing pricing update: {pricing_data['product_id']}")
        
        # Update product price in Redis
        self.redis_client.hset(f"product:{pricing_data['product_id']}", "price", pricing_data['new_price'])
    
    def process_fraud_alert(self, fraud_data):
        logger.info(f"🚨 Processing fraud alert: {fraud_data.get('transaction_id', 'unknown')}")
        
        # Store fraud alert in Redis with expiration
        alert_key = f"fraud_alert:{fraud_data.get('transaction_id', uuid.uuid4())}"
        self.redis_client.setex(alert_key, 3600, json.dumps(fraud_data))  # Expire in 1 hour
    
    def check_fraud(self, transaction_data):
        risk_score = 0
        risk_factors = []
        
        # Simple fraud detection rules
        if transaction_data['amount'] > 5000:
            risk_score += 30
            risk_factors.append('high_amount')
        
        if len(transaction_data.get('products', [])) > 5:
            risk_score += 20
            risk_factors.append('bulk_purchase')
        
        # Add randomness for demo
        import random
        if random.random() < 0.05:  # 5% chance
            risk_score += 50
            risk_factors.append('suspicious_pattern')
        
        if risk_score > 70:
            fraud_alert = {
                'event_type': 'fraud_detected',
                'transaction_id': transaction_data['event_id'],
                'risk_score': risk_score,
                'risk_factors': risk_factors,
                'timestamp': datetime.now().isoformat()
            }
            self.publish_event('fraud-alerts', fraud_alert)

# Initialize backend
backend = ECommerceBackend()

# API Routes
@app.route('/')
def serve_frontend():
    return send_from_directory('.', 'ecommerce_app.html')

@app.route('/api/products', methods=['GET'])
def get_products():
    try:
        products = []
        product_keys = backend.redis_client.keys('product:*')
        
        for key in product_keys:
            product_data = backend.redis_client.hgetall(key)
            product_id = key.split(':')[1]
            stock = backend.redis_client.get(f'stock:{product_id}') or 0
            
            products.append({
                'id': product_id,
                'name': product_data.get('name', ''),
                'price': float(product_data.get('price', 0)),
                'stock': int(stock),
                'popularity': backend.redis_client.zscore('trending_products', product_id) or 0
            })
        
        return jsonify(products)
    except Exception as e:
        logger.error(f"Error getting products: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/metrics', methods=['GET'])
def get_metrics():
    try:
        metrics = {}
        metric_keys = ['total_sales', 'orders_per_minute', 'conversion_rate']
        
        for key in metric_keys:
            value = backend.redis_client.get(f'metrics:{key}')
            metrics[key] = float(value) if value else 0
        
        # Get active users count (HyperLogLog)
        metrics['active_users'] = backend.redis_client.pfcount('active_users')
        
        return jsonify(metrics)
    except Exception as e:
        logger.error(f"Error getting metrics: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/trending', methods=['GET'])
def get_trending():
    try:
        # Get top 5 trending products
        trending = backend.redis_client.zrevrange('trending_products', 0, 4, withscores=True)
        
        result = []
        for product_id, score in trending:
            product_data = backend.redis_client.hgetall(f'product:{product_id}')
            result.append({
                'id': product_id,
                'name': product_data.get('name', ''),
                'score': int(score)
            })
        
        return jsonify(result)
    except Exception as e:
        logger.error(f"Error getting trending: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/events/transaction', methods=['POST'])
def create_transaction():
    try:
        transaction_data = request.json
        transaction_data['event_id'] = f"txn_{int(time.time())}_{uuid.uuid4().hex[:8]}"
        transaction_data['timestamp'] = datetime.now().isoformat()
        
        success = backend.publish_event('transactions', transaction_data)
        
        if success:
            return jsonify({'status': 'success', 'transaction_id': transaction_data['event_id']})
        else:
            return jsonify({'error': 'Failed to publish transaction'}), 500
            
    except Exception as e:
        logger.error(f"Error creating transaction: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/events/activity', methods=['POST'])
def create_activity():
    try:
        activity_data = request.json
        activity_data['timestamp'] = datetime.now().isoformat()
        
        success = backend.publish_event('user-activity', activity_data)
        
        if success:
            return jsonify({'status': 'success'})
        else:
            return jsonify({'error': 'Failed to publish activity'}), 500
            
    except Exception as e:
        logger.error(f"Error creating activity: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/inventory/update', methods=['POST'])
def update_inventory():
    try:
        inventory_data = request.json
        inventory_data['timestamp'] = datetime.now().isoformat()
        
        success = backend.publish_event('inventory-updates', inventory_data)
        
        if success:
            return jsonify({'status': 'success'})
        else:
            return jsonify({'error': 'Failed to publish inventory update'}), 500
            
    except Exception as e:
        logger.error(f"Error updating inventory: {e}")
        return jsonify({'error': str(e)}), 500

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)