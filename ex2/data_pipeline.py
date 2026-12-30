from abc import ABC, abstractmethod
from typing import Any, Protocol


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
    # AJOUT : vrai seulement pour un dict dont toutes les clés
    # et toutes les valeurs sont des str
    def _is_log(self, item: Any) -> bool:
        return isinstance(item, dict) and all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in item.items())

    # CHANGÉ : on utilise _is_log, pour refuser par exemple {"a": 1}
    # qui faisait planter join dans ingest
    def validate(self, data: Any) -> bool:
        return self._is_log(data) or (
            isinstance(data, list)
            and all(self._is_log(x) for x in data))

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError("Improper dict data")
        if isinstance(data, list):
            for x in data:
                self._store(": ".join(x.values()))
        else:
            self._store(": ".join(data.values()))


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class JSONPlugin:
    # AJOUT : rend un texte utilisable entre guillemets en JSON
    def _escape(self, value: str) -> str:
        # le \ en premier, sinon on doublerait ceux ajoutés ensuite
        value = value.replace("\\", "\\\\")
        value = value.replace('"', '\\"')
        # les caractères 0 à 31 (retour à la ligne, tabulation...)
        # sont interdits tels quels : on les écrit \u00XX
        for code in range(32):
            value = value.replace(chr(code), f"\\u{code:04x}")
        return value

    def process_output(self, data: list[tuple[int, str]]) -> None:
        export = []
        for rank, value in data:
            # CHANGÉ : la valeur est échappée avant d'être insérée
            export.append(f'"item_{rank}": "{self._escape(value)}"')
        print("JSON Output:")
        # CHANGÉ : {{ et }} écrivent les accolades, et la 3e paire
        # d'accolades fait exécuter le join (avant, il était affiché
        # comme du texte)
        print(f"{{{', '.join(export)}}}")


class CSVPlugin:
    # AJOUT : entoure de guillemets les valeurs qui casseraient le CSV
    def _escape(self, value: str) -> str:
        if any(char in value for char in ',"\r\n'):
            # un guillemet à l'intérieur doit être doublé
            return '"' + value.replace('"', '""') + '"'
        return value

    def process_output(self, data: list[tuple[int, str]]) -> None:
        export = []
        for _, value in data:
            # CHANGÉ : la valeur est échappée avant d'être ajoutée
            export.append(self._escape(value))
        print("CSV Output:")
        print(",".join(export))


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
                print("DataStream error - Can't process element in stream: "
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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self._processors:
            batch = []
            count = min(nb, proc.stats()[1])
            for _ in range(count):
                batch.append(proc.output())
            # AJOUT : pas d'export si le processeur n'avait rien
            if batch:
                plugin.process_output(batch)


# CHANGÉ : main suit maintenant l'exemple de l'exercice 2
def main() -> None:
    print("=== Code Nexus - Data Pipeline ===")
    print("\nInitialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()

    # CHANGÉ : les trois processeurs sont enregistrés dès le début
    print("\nRegistering Processors")
    stream.register_processor(NumericProcessor())
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())

    # CHANGÉ : nom plus parlant pour le premier lot
    first_batch: list[Any] = [
        "Hello world",
        [3.14, -1, 2.71],
        [
            {"log_level": "WARNING",
             "log_message": "Telnet access! Use ssh instead"},
            {"log_level": "INFO",
             "log_message": "User wil is connected"},
        ],
        42,
        ["Hi", "five"],
    ]
    print(f"\nSend first batch of data on stream: {first_batch}")
    stream.process_stream(first_batch)
    stream.print_processors_stats()

    # AJOUT : export de 3 éléments par processeur en CSV
    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CSVPlugin())
    stream.print_processors_stats()

    # AJOUT : deuxième lot
    second_batch: list[Any] = [
        21,
        ["I love AI", "LLMs are wonderful", "Stay healthy"],
        [
            {"log_level": "ERROR", "log_message": "500 server crash"},
            {"log_level": "NOTICE",
             "log_message": "Certificate expires in 10 days"},
        ],
        [32, 42, 64, 84, 128, 168],
        "World hello",
    ]
    print(f"\nSend another batch of data: {second_batch}")
    stream.process_stream(second_batch)
    stream.print_processors_stats()

    # AJOUT : export de 5 éléments par processeur en JSON
    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSONPlugin())
    stream.print_processors_stats()


if __name__ == "__main__":
    main()