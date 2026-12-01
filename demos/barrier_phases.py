import random
import threading
import time

PARTIES = 4
partials = [0] * PARTIES
barrier = threading.Barrier(PARTIES, action=lambda: print("-- barrier reached: shuffle done, reduce can start --"))


def worker(i):
    time.sleep(random.random() * 0.5)               
    partials[i] = (i + 1) * 100
    print(f"thread {i}: map done")
    barrier.wait()                                
    if i == 0:
        print(f"thread 0: reduce -> total = {sum(partials)}")


if __name__ == "__main__":
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(PARTIES)]
    [t.start() for t in threads]
    [t.join() for t in threads]
