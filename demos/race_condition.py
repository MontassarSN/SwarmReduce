import threading
import time

N = 20_000
counter = 0
lock = threading.Lock()


def unsafe(n):
    global counter
    for _ in range(n):
        value = counter         
        time.sleep(0)            
        counter = value + 1      


def safe(n):
    global counter
    for _ in range(n):
        with lock:               
            value = counter
            time.sleep(0)
            counter = value + 1


def run(target, label):
    global counter
    counter = 0
    threads = [threading.Thread(target=target, args=(N,)) for _ in range(2)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    print(f"{label:<14} expected {2 * N}, got {counter}")


if __name__ == "__main__":
    run(unsafe, "without lock")
    run(safe, "with Lock")
