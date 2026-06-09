import typing
import abc


class DataProcessor(abc.ABC):
    storage: list[str]
    total: int

    @abc.abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abc.abstractmethod
    def ingest(self, data: typing.Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        if not self.storage:
            raise IndexError("No data available in processor")
        rank = self.total - len(self.storage)
        value = self.storage.pop(0)
        return (rank, value)


class NumericProcessor(DataProcessor):
    def __init__(self) -> None:
        self.storage: list[str] = []
        self.total: int = 0

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            for value in data:
                if not isinstance(value, (int, float)):
                    return False
            return True
        return False

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise TypeError("Improper numeric data")
        if isinstance(data, list):
            for value in data:
                self.storage.append(str(value))
                self.total += 1
        else:
            self.storage.append(str(data))
            self.total += 1


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        self.storage: list[str] = []
        self.total: int = 0

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            for value in data:
                if not isinstance(value, str):
                    return False
            return True
        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise TypeError("Improper text data")
        if isinstance(data, list):
            for value in data:
                self.storage.append(value)
                self.total += 1
        else:
            self.storage.append(data)
            self.total += 1


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        self.storage: list[str] = []
        self.total: int = 0

    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, dict):
            if 'log_level' not in data or 'log_message' not in data:
                return False
            for key, value in data.items():
                if not isinstance(key, str) or not isinstance(value, str):
                    return False
            return True
        if isinstance(data, list):
            for item in data:
                if not isinstance(item, dict):
                    return False
                if 'log_level' not in item or 'log_message' not in item:
                    return False
                for key, value in item.items():
                    if not isinstance(key, str) or not isinstance(value, str):
                        return False
            return True
        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise TypeError("Improper log data")
        if isinstance(data, list):
            for value in data:
                self.storage.append(
                    f"{value['log_level']}: {value['log_message']}"
                )
                self.total += 1
        else:
            self.storage.append(
                f"{data['log_level']}: {data['log_message']}"
            )
            self.total += 1


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===")

    print("\nTesting Numeric Processor...")
    num = NumericProcessor()
    print(f" Trying to validate input '42': {num.validate(42)}")
    print(f" Trying to validate input 'Hello': {num.validate('Hello')}")

    print(" Test invalid ingestion of string 'foo' without prior validation:")
    try:
        num.ingest("foo")  # type: ignore[arg-type]
    except TypeError as e:
        print(f" Got exception: {e}")

    data_num: list[int | float] = [1, 2, 3, 4, 5]
    print(f" Processing data: {data_num}")
    num.ingest(data_num)
    print(" Extracting 3 values...")
    for _ in range(3):
        rank, val = num.output()
        print(f" Numeric value {rank}: {val}")

    print("\nTesting Text Processor...")
    text = TextProcessor()
    print(f" Trying to validate input '42': {text.validate(42)}")

    data_text = ['Hello', 'Nexus', 'World']
    print(f" Processing data: {data_text}")
    text.ingest(data_text)
    print(" Extracting 1 value...")
    rank, val = text.output()
    print(f" Text value {rank}: {val}")

    print("\nTesting Log Processor...")
    log = LogProcessor()
    print(f" Trying to validate input 'Hello': {log.validate('Hello')}")

    data_log = [
        {'log_level': 'NOTICE', 'log_message': 'Connection to server'},
        {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}
    ]
    print(f" Processing data: {data_log}")
    log.ingest(data_log)
    print(" Extracting 2 values...")
    for _ in range(2):
        rank, val = log.output()
        print(f" Log entry {rank}: {val}")
