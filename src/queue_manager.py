import redis
import json
import logging
import os
from typing import Dict, Any

logger = logging.getLogger(__name__)

class RedisQueueManager:
    def __init__(self, host='localhost', port=6379, db=0):
        self.r = redis.Redis(host=host, port=port, db=db)
        try:
            self.r.ping()
            logger.info(f"Connected to Redis at {host}:{port}")
        except redis.ConnectionError:
            logger.error(f"Could not connect to Redis at {host}:{port}")

    def push(self, key: str, value: dict):
        """
        Pushes a dictionary value to the end of the list (queue) identified by key.
        FIFO: Push Right, Pop Left.
        """
        try:
            # Add prefix to separate from other potential redis keys
            redis_key = f"queue:{key}"
            payload = json.dumps(value)
            self.r.rpush(redis_key, payload)
            # logger.debug(f"Pushed to {redis_key}: {payload}")
        except Exception as e:
            logger.error(f"Error pushing to {key}: {e}")

    def pop(self, key: str):
        """
        Pops the first item from the list (queue) identified by key.
        FIFO: Pop Left.
        """
        try:
            redis_key = f"queue:{key}"
            item = self.r.lpop(redis_key)
            if item:
                return json.loads(item)
            return None
        except Exception as e:
            logger.error(f"Error popping from {key}: {e}")
            return None

    def pop_all(self) -> Dict[str, Any]:
        """
        Pops one item from EVERY active queue.
        Returns a dictionary {topic_key: payload}.
        """
        results = {}
        try:
            # 1. Get all queue keys
            keys = self.r.keys("queue:*")
            
            # 2. Iterate and Pop
            for k in keys:
                key_str = k.decode('utf-8')
                topic = key_str.replace("queue:", "")
                
                # Pop from this specific queue
                item_json = self.r.lpop(key_str)
                
                if item_json:
                    try:
                        results[topic] = json.loads(item_json)
                    except:
                        results[topic] = item_json
                        
            return results
        except Exception as e:
            logger.error(f"Error in pop_all: {e}")
            return {}

    def get_queue_length(self, key: str) -> int:
        try:
            return self.r.llen(f"queue:{key}")
        except:
            return 0
