from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    def __init__(self) -> None:
        self._data: list[tuple[int, str]] = []  # la file
        self._rank: int = 0                     # prochain rang

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def stats(self) -> tuple[int, int]:
        return (self._rank, len(self._data))

    def _store(self, value: str) -> None:
        self._data.append((self._rank, value))
        self._rank += 1

    def output(self) -> tuple[int, str]:
        return self._data.pop(0)


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return isinstance(data, int | float) or (
            isinstance(data, list)
            and all(isinstance(x, int | float) for x in data))

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        if isinstance(data, list):
            for x in data:
                self._store(str(x))
        else:
            self._store(str(data))


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return isinstance(data, str) or (
            isinstance(data, list)
            and all(isinstance(x, str) for x in data))

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper string data")
        if isinstance(data, list):
            for x in data:
                self._store(x)
        else:
            self._store(data)


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        return isinstance(data, dict) or (
            isinstance(data, list)
            and all(isinstance(x, dict) for x in data))

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper dict data")
        if isinstance(data, list):
            for x in data:
                self._store(": ".join(x.values()))
        else:
            self._store(": ".join(data.values()))


class DataStream:
    def __init__(self) -> None:
        self._processors: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self._processors.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            for proc in self._processors:
                if proc.validate(element):
                    proc.ingest(element)
                    break
            else:
                print(f"DataStream error - Can't process element in stream: "
                      f"{element}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if self._processors == []:
            print("No processor found, no data")
            return
        for proc in self._processors:
            items, nbr = proc.stats()
            processor_name = type(proc).__name__.replace("Processor",
                                                         " Processor")
            print(f"{processor_name}: "
                  f"total {items} items processed, "
                  f"remaining {nbr} on processor")


def main() -> None:
    print("=== Code Nexus - Data Processor ===")
    stream = DataStream()
    print("\nInitialize Data Stream...")
    stream.print_processors_stats()
    print("\nRegistering Numeric Processor\n")
    num = NumericProcessor()
    stream.register_processor(num)
    bordel = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {
                'log_level': 'WARNING',
                'log_message': 'Telnet access! Use ssh instead'
            },
            {
                'log_level': 'INFO',
                'log_message': 'User wil is connected'
            }
        ],
        42,
        ['Hi', 'five']
    ]
    stream.process_stream(bordel)
    stream.print_processors_stats()
    print("\nRegistering other data processors")
    text = TextProcessor()
    log = LogProcessor()
    stream.register_processor(text)
    stream.register_processor(log)
    print("Sending same batch agin")
    stream.process_stream(bordel)
    stream.print_processors_stats()
    for i in range(3):
        num.output()
    for f in range(2):
        text.output()
    for g in range(1):
        log.output()
    print(f"\nConsume some elements from the data processors:"
          f"Numeric {i + 1}, Text {f + 1}, Log {g + 1}")
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
