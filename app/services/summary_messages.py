from dataclasses import dataclass


MESSAGE_LIMIT = 4096


@dataclass(frozen=True, slots=True)
class MessagePart:
    number: int
    body: str


def utf16_units(text: str) -> int:
    return sum(2 if ord(character) > 0xFFFF else 1 for character in text)


def split_summary(text: str) -> tuple[MessagePart, ...]:
    """Split plain text into messages, retaining every code point in the payload."""
    if not text.strip():
        raise ValueError("summary text must not be blank")
    if utf16_units(text) <= MESSAGE_LIMIT:
        return (MessagePart(1, text),)

    digits = 1
    while True:
        # Reserve enough space for both numbers before deciding where to split.
        number = "9" * digits
        capacity = MESSAGE_LIMIT - utf16_units(f"Часть {number}/{number}\n")
        chunks = _split_payload(text, capacity)
        total = len(chunks)
        if len(str(total)) <= digits:
            return tuple(
                MessagePart(index, f"Часть {index}/{total}\n{chunk}")
                for index, chunk in enumerate(chunks, 1)
            )
        digits = len(str(total))


def _split_payload(text: str, capacity: int) -> list[str]:
    chunks = []
    start = 0
    while start < len(text):
        end = start
        units = 0
        newline = start
        while end < len(text):
            size = 2 if ord(text[end]) > 0xFFFF else 1
            if units + size > capacity:
                break
            units += size
            end += 1
            if text[end - 1] == "\n":
                newline = end
        if end < len(text) and newline > start and text[start:newline].strip():
            end = newline
        chunks.append(text[start:end])
        start = end
    return chunks
