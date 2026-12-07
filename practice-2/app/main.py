"""Точка входа: запускает продюсер и оба консьюмера в отдельных потоках.

    python -m app.main                 # все три компонента
    python -m app.main producer single # только перечисленные
"""

import logging
import signal
import sys
import threading

from . import config
from .batch_consumer import BatchMessageConsumer
from .producer import MessageProducer
from .single_consumer import SingleMessageConsumer

COMPONENTS = {
    "producer": MessageProducer,
    "single": SingleMessageConsumer,
    "batch": BatchMessageConsumer,
}


def main() -> None:
    config.setup_logging()
    log = logging.getLogger("main")

    names = sys.argv[1:] or list(COMPONENTS)
    unknown = set(names) - COMPONENTS.keys()
    if unknown:
        sys.exit(f"Неизвестные компоненты: {sorted(unknown)}. Доступны: {list(COMPONENTS)}")

    stop = threading.Event()
    # docker stop шлёт SIGTERM: корректно закрываем продюсер (flush) и консьюмеры (close).
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    threads = [
        threading.Thread(target=COMPONENTS[name]().run, args=(stop,), name=name)
        for name in names
    ]
    for t in threads:
        t.start()
    log.info("Запущено: %s", ", ".join(names))

    while any(t.is_alive() for t in threads):
        for t in threads:
            t.join(timeout=0.5)
    log.info("Приложение остановлено")


if __name__ == "__main__":
    main()
