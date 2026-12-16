"""Pure rule evaluation. History belongs to the same device, newest first."""

TARGET = 42
THRESHOLD = 5
LENGTH = 10
INSTANT = "instant"
SUSTAINED = "sustained"


def evaluate(device_id: int, value: float, previous: list[float]) -> list[str]:
    if device_id != TARGET or value <= THRESHOLD:
        return []

    matches = [INSTANT]
    # The current packet completes the run only if exactly nine predecessors
    # exceeded the threshold. A tenth predecessor would mean a repeated alert.
    run_before = 0
    for earlier in previous[:LENGTH]:
        if earlier <= THRESHOLD:
            break
        run_before += 1
    if run_before == LENGTH - 1:
        matches.append(SUSTAINED)
    return matches
