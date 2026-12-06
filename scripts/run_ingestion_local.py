import json

from calango.extract import Entity
from calango.storage import extract_and_load


def main() -> None:
    for entity in Entity:
        print(json.dumps(extract_and_load(entity)))


if __name__ == "__main__":
    main()
