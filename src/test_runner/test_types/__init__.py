from src.base.setup_config import setup_config

CONFIG = setup_config()

PRODUCE_TO_TOPIC: str = CONFIG["environment"]["kafka_topics"]["pipeline"]["logserver_in"]
