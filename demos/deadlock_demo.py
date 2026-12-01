import threading
import time

a, b = threading.Lock(), threading.Lock()


def worker(first, second, name, results):
    with first:
        time.sleep(0.2)                         
        if second.acquire(timeout=1.0):
            second.release()
            results[name] = "ok"
        else:
            results[name] = "DEADLOCK detected (timeout)"


def run(order1, order2, title):
    results = {}
    t1 = threading.Thread(target=worker, args=(*order1, "T1", results))
    t2 = threading.Thread(target=worker, args=(*order2, "T2", results))
    t1.start(); t2.start(); t1.join(); t2.join()
    print(f"{title:<26} {results}")


if __name__ == "__main__":
    run((a, b), (b, a), "opposite lock order")
    run((a, b), (a, b), "same lock order (fixed)")
