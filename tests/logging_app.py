import logging

from valq import Queue

handler = logging.NullHandler()
logging.getLogger().addHandler(handler)

queue = Queue("logging-app")
