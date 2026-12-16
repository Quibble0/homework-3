import time
import threading
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
import multiprocessing as mp
import random
from concurrent.futures import ProcessPoolExecutor
import math
import asyncio


#1
def task_a():
    start = time.perf_counter() - zero
    print('task_a: начало')
    time.sleep(3)
    end = time.perf_counter() - zero
    print('task_a: конец')
    results['task_a'] = (start, end)


def task_b():
    start = time.perf_counter() - zero
    print('task_b: начало')
    time.sleep(5)
    end = time.perf_counter() - zero
    print('task_b: конец')
    results['task_b'] = (start, end)


def show_results():
    events = {}
    for name in ['task_a', 'task_b']:
        start, end = results[name]
        for moment, action in [(start, 'START'), (end, 'END')]:
            moment = round(moment, 1)
            if moment not in events:
                events[moment] = {}
            events[moment][name] = action

    print('Время | task_a | task_b')
    print('------+--------+--------')
    for moment in sorted(events):
        a = events[moment].get('task_a', '')
        b = events[moment].get('task_b', '')
        print(f'{moment:5.1f} | {a:6} | {b:6}')

    print('Диаграмма:')
    for name in ['task_a', 'task_b']:
        start, end = results[name]
        line = ' ' * round(start * 4) + '[' + '=' * round((end - start) * 4) + ']'
        print(f'{name}: {line:40} {start:.1f} - {end:.1f}')
    assert len(results) == 2
    assert results['task_a'][1] - results['task_a'][0] >= 3
    assert results['task_b'][1] - results['task_b'][0] >= 5


if __name__ == "__main__":
    print("\nЗадача 1")
    for concurrent in [False, True]:
        print('\nКонкурентное выполнение:' if concurrent else '\nПоследовательное выполнение:')
        times = []
        for _ in range(3):
            results = {}
            zero = time.perf_counter()
            if concurrent:
                a = threading.Thread(target=task_a)
                b = threading.Thread(target=task_b)
                a.start()
                b.start()
                a.join()
                b.join()
            else:
                task_a()
                task_b()
            total = time.perf_counter() - zero
            times.append(total)
            show_results()
            print(f'Общее время: {total:.1f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('Вывод: при конкурентном запуске ожидания перекрываются, поэтому время близко к 5, а не 8 секундам.')


#2
def download(number):
    global active, maximum
    name = f'file_{number}.txt'
    with lock:
        active += 1
        maximum = max(maximum, active)
        print(f'Начало загрузки {name}')
    start = time.perf_counter()
    time.sleep(durations[number - 1])
    elapsed = time.perf_counter() - start
    with lock:
        active -= 1
        print(f'Завершение загрузки {name}')
    return name, elapsed


def worker(number):
    results[number - 1] = download(number)


if __name__ == "__main__":
    print("\nЗадача 2")
    lock = threading.Lock()
    durations = [1, 2, 1, 3, 2, 1, 2, 1, 3, 2]
    for mode in ['Последовательно', 'Thread', 'ThreadPoolExecutor']:
        print(f'\n{mode}')
        times = []
        for _ in range(3):
            active = 0
            maximum = 0
            results = [None] * 10
            start = time.perf_counter()
            if mode == 'Последовательно':
                results = [download(i) for i in range(1, 11)]
            elif mode == 'Thread':
                threads = [threading.Thread(target=worker, args=(i,)) for i in range(1, 11)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
            else:
                with ThreadPoolExecutor(max_workers=3) as pool:
                    results = list(pool.map(download, range(1, 11)))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            for name, duration in results:
                print(f'{name}: {duration:.2f} сек.')
            assert [name for name, duration in results] == [f'file_{i}.txt' for i in range(1, 11)]
            assert active == 0
            assert maximum <= (1 if mode == 'Последовательно' else 3 if mode == 'ThreadPoolExecutor' else 10)
            print(f'Максимум одновременных загрузок: {maximum}')
            print(f'Общее время: {elapsed:.2f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('Пул ограничивает число активных потоков, поэтому снижает нагрузку на память и сеть.')


#3
def increment(delay):
    global counter
    for i in range(100000):
        value = counter
        if delay and i % 100 == 0:
            time.sleep(0.0001)
        counter = value + 1


if __name__ == "__main__":
    print("\nЗадача 3")
    for delay in [False, True]:
        print('\nС задержкой:' if delay else '\nБез задержки:')
        for _ in range(3):
            counter = 0
            threads = [threading.Thread(target=increment, args=(delay,)) for _ in range(5)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            print(f'Результат: {counter}, ожидается: 500000, разница: {500000 - counter}')
    print('Потоки могут прочитать одинаковое значение и записать одинаковый результат.')
    print('Критическая секция: чтение counter, увеличение и запись нового значения.')


#4
def increment_value(i):
    global counter
    value = counter
    if i % 100 == 0:
        time.sleep(0.0001)
    counter = value + 1


def increment(use_lock):
    for i in range(100000):
        if use_lock:
            with lock:
                increment_value(i)
        else:
            increment_value(i)


if __name__ == "__main__":
    print("\nЗадача 4")
    lock = threading.Lock()
    for use_lock in [False, True]:
        print('\nС блокировкой:' if use_lock else '\nБез блокировки:')
        times = []
        for _ in range(3):
            counter = 0
            start = time.perf_counter()
            threads = [threading.Thread(target=increment, args=(use_lock,)) for _ in range(5)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            print(f'Счётчик: {counter}, ожидается: 500000, время: {elapsed:.3f} сек.')
            if use_lock:
                assert counter == 500000
        print(f'Среднее время: {sum(times) / len(times):.3f} сек.')
    print('Lock позволяет только одному потоку читать и изменять счётчик. Конструкция with освобождает блокировку даже при исключении.')


#5
class BankAccount:
    def __init__(self, balance, use_lock):
        self.balance = balance
        self.lock = threading.Lock()
        self.use_lock = use_lock

    def withdraw_money(self, amount):
        if amount > self.balance:
            print(f'Снятие {amount} руб. отклонено')
            return False
        time.sleep(0.01)
        self.balance -= amount
        print(f'Снято {amount} руб., баланс: {self.balance}')
        return True

    def withdraw(self, amount):
        if self.use_lock:
            with self.lock:
                return self.withdraw_money(amount)
        return self.withdraw_money(amount)


def worker(number):
    results[number] = account.withdraw(1000)


if __name__ == "__main__":
    print("\nЗадача 5")
    for use_lock in [False, True]:
        print('\nС блокировкой:' if use_lock else '\nБез блокировки:')
        account = BankAccount(10000, use_lock)
        results = [False] * 20
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(20)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        successful = results.count(True)
        rejected = results.count(False)
        expected = 10000 - successful * 1000
        print('Начальный баланс: 10000 руб.')
        print(f'Успешных операций: {successful}')
        print(f'Отклонённых операций: {rejected}')
        print(f'Итоговый баланс: {account.balance} руб.')
        print(f'Баланс соответствует операциям: {account.balance == expected}')
        print(f'Баланс неотрицательный: {account.balance >= 0}')
        if use_lock:
            assert successful == 10 and rejected == 10 and account.balance == 0
    print('Без блокировки несколько потоков могут проверить баланс до того, как он изменится.')


#6
class BankAccount:
    def __init__(self, balance, use_lock):
        self.balance = balance
        self.lock = threading.Lock()
        self.use_lock = use_lock
        self.journal = []

    def change_balance(self, amount):
        old_balance = self.balance
        if old_balance + amount < 0:
            self.journal.append((amount, False))
            print(f'Операция {amount:+} отклонена')
            return
        time.sleep(0.01)
        self.balance = old_balance + amount
        self.journal.append((amount, True))
        print(f'Операция {amount:+} выполнена, баланс: {self.balance}')

    def deposit(self, amount):
        if self.use_lock:
            with self.lock:
                self.change_balance(amount)
        else:
            self.change_balance(amount)

    def withdraw(self, amount):
        if self.use_lock:
            with self.lock:
                self.change_balance(-amount)
        else:
            self.change_balance(-amount)


if __name__ == "__main__":
    print("\nЗадача 6")
    for use_lock in [False, True]:
        print('\nС блокировкой:' if use_lock else '\nБез блокировки:')
        initial = 10000
        account = BankAccount(initial, use_lock)
        threads = []
        for method, amount, count in [(account.deposit, 500, 5), (account.withdraw, 700, 10), (account.withdraw, 300, 5)]:
            for _ in range(count):
                threads.append(threading.Thread(target=method, args=(amount,)))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        expected = initial
        print('Журнал операций:')
        for amount, success in account.journal:
            print(f'{amount:+} руб.:', 'выполнено' if success else 'отклонено')
            if success:
                expected += amount
        print(f'Начальный баланс: {initial}')
        print(f'Итоговый баланс: {account.balance}')
        print(f'Баланс по журналу: {expected}')
        print(f'Совпадение: {account.balance == expected}')
        if use_lock:
            assert len(account.journal) == 20 and account.balance == expected == 4000
    print('Без блокировки потоки могут перезаписывать изменения баланса друг друга.')


#7
class BankAccount:
    def __init__(self, balance, lock):
        self.balance = balance
        self.lock = lock

    def get_balance(self):
        with self.lock:
            return self.balance

    def withdraw(self, amount):
        with self.lock:
            if amount > self.balance:
                return False
            self.balance -= amount
            return True

    def withdraw_with_report(self, amount):
        with self.lock:
            success = self.withdraw(amount)
            print(f'Запрошено: {amount} руб.')
            print('Снятие выполнено' if success else 'Снятие отклонено')
            print(f'Остаток: {self.get_balance()} руб.')


if __name__ == "__main__":
    print("\nЗадача 7")
    for lock in [threading.RLock(), threading.Lock()]:
        account = BankAccount(10000, lock)
        print(f'\nПроверка {type(lock).__name__}:')
        thread = threading.Thread(target=account.withdraw_with_report, args=(1000,), daemon=True)
        thread.start()
        thread.join(timeout=1)
        if thread.is_alive():
            print('Поток заблокировался при повторном захвате Lock.')
        else:
            assert account.get_balance() == 9000
            print('Поток завершился успешно.')
    print('RLock позволяет одному потоку повторно захватывать ту же блокировку, а обычный Lock этого не позволяет.')


#8
def producer(number):
    for i in range(5):
        order_id = (number - 1) * 5 + i + 1
        order = (order_id, products[i], i + 1)
        orders.put(order)
        print(f'Производитель {number}: заказ {order}')


def consumer(number):
    while True:
        order = orders.get()
        if order is None:
            orders.task_done()
            break
        order_id, product, quantity = order
        time.sleep(0.1)
        with lock:
            processed.append(order_id)
            print(f'Потребитель {number}: обработан заказ {order_id}, {product}, {quantity} шт.')
        orders.task_done()


if __name__ == "__main__":
    print("\nЗадача 8")
    orders = Queue()
    processed = []
    lock = threading.Lock()
    products = ['Книга', 'Ручка', 'Тетрадь', 'Карандаш', 'Линейка']
    producers = [threading.Thread(target=producer, args=(i,)) for i in range(1, 3)]
    consumers = [threading.Thread(target=consumer, args=(i,)) for i in range(1, 4)]
    for thread in consumers + producers:
        thread.start()
    for thread in producers:
        thread.join()
    for _ in consumers:
        orders.put(None)
    orders.join()
    for thread in consumers:
        thread.join()
    assert sorted(processed) == list(range(1, 11))
    print(f'Обработано заказов: {len(processed)} из 10')
    print('Queue сама синхронизирует добавление и получение заказов, а join ждёт их обработки.')


#9
def calculate(number):
    total = 0
    for i in range(1, number + 1):
        total += i * i
    return total


def square_worker(index, number, queue):
    queue.put((index, calculate(number)))


if __name__ == "__main__":
    print("\nЗадача 9")
    numbers = [1000000, 1200000, 1400000, 1600000]
    for parallel in [False, True]:
        times = []
        print('\nПараллельно:' if parallel else '\nПоследовательно:')
        for _ in range(3):
            start = time.perf_counter()
            if parallel:
                queue = mp.Queue()
                processes = [mp.Process(target=square_worker, args=(i, n, queue)) for i, n in enumerate(numbers)]
                for process in processes:
                    process.start()
                results = [0] * 4
                for _ in processes:
                    index, value = queue.get()
                    results[index] = value
                for process in processes:
                    process.join()
                queue.close()
            else:
                results = [calculate(n) for n in numbers]
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            print(f'Результаты: {results}, время: {elapsed:.3f} сек.')
            expected = [n * (n + 1) * (2 * n + 1) // 6 for n in numbers]
            assert results == expected
        print(f'Среднее время: {sum(times) / len(times):.3f} сек.')
    print('Для маленьких задач запуск процессов и обмен результатами могут занимать больше времени, чем сами вычисления.')


#10
def process_chunk(data):
    return min(data), max(data), sum(data)


def chunk_worker(data, queue):
    queue.put(process_chunk(data))


def combine(results):
    return min(r[0] for r in results), max(r[1] for r in results), sum(r[2] for r in results)


if __name__ == "__main__":
    print("\nЗадача 10")
    data = [random.randint(1, 1000) for _ in range(10000000)]
    size = len(data) // 4
    chunks = [data[i:i + size] for i in range(0, len(data), size)]
    expected = process_chunk(data)
    averages = []
    for parallel in [False, True]:
        print('\nПараллельно:' if parallel else '\nПоследовательно:')
        times = []
        for _ in range(3):
            start = time.perf_counter()
            if parallel:
                queue = mp.Queue()
                processes = [mp.Process(target=chunk_worker, args=(chunk, queue)) for chunk in chunks]
                for process in processes:
                    process.start()
                results = [queue.get() for _ in processes]
                for process in processes:
                    process.join()
                queue.close()
            else:
                results = [process_chunk(chunk) for chunk in chunks]
            result = combine(results)
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            print(f'Минимум: {result[0]}, максимум: {result[1]}, сумма: {result[2]}')
            print(f'Время: {elapsed:.3f} сек.')
            assert result == expected
        average = sum(times) / len(times)
        averages.append(average)
        print(f'Среднее время: {average:.3f} сек.')
    print(f'Ускорение: {averages[0] / averages[1]:.2f} раза')
    print('Результаты совпадают с обработкой всего массива.')


#11
def calculate_factorial(number):
    if number < 0:
        raise ValueError('Число должно быть неотрицательным')
    result = 1
    for i in range(1, number + 1):
        result *= i
    return result


def safe_calculate(number):
    try:
        return number, calculate_factorial(number), None
    except Exception as error:
        return number, None, str(error)


def factorial_worker(number, queue):
    queue.put(safe_calculate(number))


if __name__ == "__main__":
    print("\nЗадача 11")
    numbers = list(range(100, 1100, 50))
    expected = {n: math.factorial(n) for n in numbers}
    for mode in ['Последовательно', 'Process', 'ProcessPoolExecutor']:
        print(f'\n{mode}')
        times = []
        for _ in range(3):
            start = time.perf_counter()
            if mode == 'Последовательно':
                results = [safe_calculate(n) for n in numbers]
            elif mode == 'Process':
                queue = mp.Queue()
                processes = [mp.Process(target=factorial_worker, args=(n, queue)) for n in numbers]
                for process in processes:
                    process.start()
                results = [queue.get() for _ in processes]
                for process in processes:
                    process.join()
                queue.close()
            else:
                with ProcessPoolExecutor(max_workers=4) as pool:
                    futures = [pool.submit(safe_calculate, n) for n in numbers]
                    results = []
                    for n, future in zip(numbers, futures):
                        try:
                            results.append(future.result())
                        except Exception as error:
                            results.append((n, None, str(error)))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            correct = True
            for n, value, error in sorted(results):
                if error is not None:
                    print(f'{n}: ошибка {error}')
                    correct = False
                else:
                    print(f'{n}!: {str(value)[:15]}... ({len(str(value))} цифр)')
                    if value != expected[n]:
                        correct = False
            print(f'Результаты правильные: {correct and len(results) == 20}')
            print(f'Время: {elapsed:.3f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.3f} сек.')
    print('Пул повторно использует четыре процесса вместо создания отдельного процесса для каждого числа.')


#12
def simulate(city):
    name, population, infected = city
    for _ in range(1000):
        new_infected = 0.002 * infected * (population - infected) / population
        recovered = 0.001 * infected
        infected = infected + new_infected - recovered
        infected = max(0, min(population, infected))
    return name, round(infected)


if __name__ == "__main__":
    print("\nЗадача 12")
    for count in [4, 20, 100]:
        cities = [(f'Город {i + 1}', 10000 + i * 100, 20 + i) for i in range(count)]
        expected = [simulate(city) for city in cities]
        print(f'\nКоличество населённых пунктов: {count}')
        for parallel in [False, True]:
            times = []
            print('Параллельно:' if parallel else 'Последовательно:')
            for _ in range(3):
                start = time.perf_counter()
                if parallel:
                    with ProcessPoolExecutor(max_workers=4) as pool:
                        results = list(pool.map(simulate, cities))
                else:
                    results = [simulate(city) for city in cities]
                elapsed = time.perf_counter() - start
                times.append(elapsed)
                assert results == expected
                print(f'Время: {elapsed:.4f} сек.')
            for name, infected in results:
                print(f'{name}: заражённых {infected}')
            print(f'Среднее время: {sum(times) / len(times):.4f} сек.')
            print('Результаты совпадают.')
    print('При увеличении числа городов растёт объём вычислений. Пул распределяет их между четырьмя процессами.')


#13
def statistics(numbers):
    return sum(numbers), sum(numbers) / len(numbers), min(numbers), max(numbers)


def show(result):
    print(f'Сумма: {result[0]}, среднее: {result[1]}, минимум: {result[2]}, максимум: {result[3]}')


def first_pipe(connection, seed):
    generator = random.Random(seed)
    numbers = [generator.randint(1, 100) for _ in range(100)]
    connection.send(numbers)
    result = connection.recv()
    show(result)
    assert result == statistics(numbers)
    connection.close()


def second_pipe(connection):
    numbers = connection.recv()
    connection.send(statistics(numbers))
    connection.close()


def first_queue(requests, responses, seed):
    generator = random.Random(seed)
    numbers = [generator.randint(1, 100) for _ in range(100)]
    requests.put(numbers)
    result = responses.get()
    show(result)
    assert result == statistics(numbers)


def second_queue(requests, responses):
    numbers = requests.get()
    responses.put(statistics(numbers))


if __name__ == "__main__":
    print("\nЗадача 13")
    seed = random.randint(1, 1000000)
    print('Pipe:', flush=True)
    a, b = mp.Pipe()
    first = mp.Process(target=first_pipe, args=(a, seed))
    second = mp.Process(target=second_pipe, args=(b,))
    first.start()
    second.start()
    a.close()
    b.close()
    first.join()
    second.join()
    assert first.exitcode == second.exitcode == 0

    print('Queue:', flush=True)
    requests = mp.Queue()
    responses = mp.Queue()
    first = mp.Process(target=first_queue, args=(requests, responses, seed))
    second = mp.Process(target=second_queue, args=(requests, responses))
    first.start()
    second.start()
    first.join()
    second.join()
    requests.close()
    responses.close()
    assert first.exitcode == second.exitcode == 0
    print('Pipe связывает два конца канала. Queue удобна для обмена между несколькими процессами; здесь используются две очереди для двух направлений.')


#14
def withdraw(balance):
    value = balance.value
    if value < 100:
        return False
    time.sleep(0.001)
    balance.value = value - 100
    return True


def bank_worker(balance, lock, queue):
    successful = 0
    for _ in range(100):
        if lock is not None:
            with lock:
                success = withdraw(balance)
        else:
            success = withdraw(balance)
        if success:
            successful += 1
    queue.put(successful)


if __name__ == "__main__":
    print("\nЗадача 14")
    for use_lock in [False, True]:
        print('\nС блокировкой:' if use_lock else '\nБез блокировки:')
        balance = mp.Value('i', 100000, lock=False)
        lock = mp.Lock() if use_lock else None
        queue = mp.Queue()
        processes = [mp.Process(target=bank_worker, args=(balance, lock, queue)) for _ in range(10)]
        for process in processes:
            process.start()
        successful = sum(queue.get() for _ in processes)
        for process in processes:
            process.join()
        queue.close()
        expected = 100000 - successful * 100
        print(f'Успешных операций: {successful}')
        print(f'Отклонённых операций: {1000 - successful}')
        print(f'Итоговый баланс: {balance.value}')
        print(f'Ожидаемый баланс по операциям: {expected}')
        print(f'Совпадение: {balance.value == expected}')
        if use_lock:
            assert successful == 1000 and balance.value == 0
    print('Без общей блокировки процессы могут прочитать один баланс и перезаписать результаты друг друга.')


#15
async def task_a():
    start = time.perf_counter() - zero
    print('task_a: начало')
    await asyncio.sleep(3)
    end = time.perf_counter() - zero
    print('task_a: конец')
    results['task_a'] = (start, end)


async def task_b():
    start = time.perf_counter() - zero
    print('task_b: начало')
    await asyncio.sleep(5)
    end = time.perf_counter() - zero
    print('task_b: конец')
    results['task_b'] = (start, end)


async def main():
    global zero, results
    for concurrent in [False, True]:
        print('\nКонкурентно:' if concurrent else '\nПоследовательно:')
        times = []
        for _ in range(3):
            results = {}
            zero = time.perf_counter()
            if concurrent:
                await asyncio.gather(task_a(), task_b())
            else:
                await task_a()
                await task_b()
            elapsed = time.perf_counter() - zero
            times.append(elapsed)
            print('Диаграмма:')
            for name in ['task_a', 'task_b']:
                start, end = results[name]
                line = ' ' * round(start * 4) + '[' + '=' * round((end - start) * 4) + ']'
                print(f'{name}: {line:40} {start:.1f} - {end:.1f}')
            assert len(results) == 2
            assert results['task_a'][1] - results['task_a'][0] >= 3
            assert results['task_b'][1] - results['task_b'][0] >= 5
            print(f'Общее время: {elapsed:.2f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('Как в задаче 1, ожидания перекрываются: около 8 секунд последовательно и 5 конкурентно.')
    print('Во время await управление получает другая корутина. Это не параллельное выполнение вычислений.')


if __name__ == "__main__":
    print("\nЗадача 15")
    asyncio.run(main())


#16
async def process_order(order_id):
    started.append(order_id)
    print(f'Начало обработки заказа {order_id}')
    await asyncio.sleep(durations[order_id - 1])
    finished.append(order_id)
    print(f'Заказ {order_id} обработан')
    return order_id, 'Обработан'


async def main():
    global started, finished
    for concurrent in [False, True]:
        print('\nКонкурентно:' if concurrent else '\nПоследовательно:')
        times = []
        for _ in range(3):
            started = []
            finished = []
            start = time.perf_counter()
            if concurrent:
                results = await asyncio.gather(*(process_order(i) for i in range(1, 11)))
            else:
                results = []
                for i in range(1, 11):
                    results.append(await process_order(i))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            print('Результаты:', results)
            print('Порядок начала:', started)
            print('Порядок завершения:', finished)
            assert results == [(i, 'Обработан') for i in range(1, 11)]
            assert sorted(started) == sorted(finished) == list(range(1, 11))
            print(f'Общее время: {elapsed:.2f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('Заказы завершаются в разном порядке, потому что время их обработки различается.')


if __name__ == "__main__":
    print("\nЗадача 16")
    durations = [random.randint(1, 4) for _ in range(10)]
    asyncio.run(main())


#17
async def process_order(order_id, semaphore):
    global active, maximum
    async with semaphore:
        active += 1
        maximum = max(maximum, active)
        print(f'Начало заказа {order_id}, активных задач: {active}')
        await asyncio.sleep(durations[order_id - 1])
        active -= 1
        print(f'Конец заказа {order_id}, активных задач: {active}')
        return order_id, 'Обработан'


async def main():
    global active, maximum
    averages = []
    for limit in [1, 3, 5, 15]:
        print(f'\nОграничение: {limit}')
        times = []
        for _ in range(3):
            active = 0
            maximum = 0
            semaphore = asyncio.Semaphore(limit)
            start = time.perf_counter()
            results = await asyncio.gather(*(process_order(i, semaphore) for i in range(1, 16)))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            assert results == [(i, 'Обработан') for i in range(1, 16)]
            assert active == 0 and maximum <= limit
            print(f'Обработано: {len(results)}, максимум активных: {maximum}')
            print(f'Общее время: {elapsed:.2f} сек.')
        averages.append(sum(times) / len(times))
    print('\nОграничение | Среднее время')
    for limit, average in zip([1, 3, 5, 15], averages):
        print(f'{limit:11} | {average:.2f} сек.')
    print('Семафор ограничивает количество задач, одновременно использующих ресурс. async with автоматически освобождает разрешение.')


if __name__ == "__main__":
    print("\nЗадача 17")
    durations = [random.randint(1, 4) for _ in range(15)]
    asyncio.run(main())


#18
async def fetch_data(source_id):
    print(f'Запрос к источнику {source_id}')
    await asyncio.sleep(durations[source_id - 1])
    if errors[source_id - 1]:
        raise ValueError(f'Источник {source_id} недоступен')
    return source_id, f'Данные источника {source_id}'


async def limited_fetch(source_id, semaphore):
    async with semaphore:
        return await fetch_data(source_id)


async def main():
    for limited in [False, True]:
        print('\nОграничение: 4 запроса' if limited else '\nБез ограничения:')
        times = []
        for _ in range(3):
            start = time.perf_counter()
            if limited:
                semaphore = asyncio.Semaphore(4)
                tasks = [limited_fetch(i, semaphore) for i in range(1, 11)]
            else:
                tasks = [fetch_data(i) for i in range(1, 11)]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            failed = []
            successful = []
            print('Успешные запросы:')
            for i, result in enumerate(results, 1):
                if isinstance(result, Exception):
                    failed.append(i)
                else:
                    successful.append(result[0])
                    print(result)
            print('Источники с ошибками:', failed)
            assert sorted(successful + failed) == list(range(1, 11))
            assert failed == [i for i in range(1, 11) if errors[i - 1]]
            print(f'Общее время: {elapsed:.2f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('return_exceptions=True позволяет получить результаты остальных запросов, даже если некоторые завершились ошибкой.')


if __name__ == "__main__":
    print("\nЗадача 18")
    durations = [random.randint(1, 5) for _ in range(10)]
    errors = [random.random() < 0.3 for _ in range(10)]
    asyncio.run(main())


#19
async def worker(number):
    print(f'Задача {number}: выполняется')
    try:
        await asyncio.sleep(10)
        print(f'Задача {number}: завершена')
        return number
    except asyncio.CancelledError:
        print(f'Задача {number}: отменена')
        raise


async def main():
    tasks = []
    for i in range(1, 6):
        task = asyncio.create_task(worker(i))
        tasks.append(task)
        print(f'Задача {i}: создана')
    await asyncio.sleep(3)
    tasks[0].cancel()
    tasks[1].cancel()
    completed = []
    cancelled = []
    for i, task in enumerate(tasks, 1):
        try:
            completed.append(await task)
        except asyncio.CancelledError:
            cancelled.append(i)
    print('\nИтоговые состояния:')
    for i, task in enumerate(tasks, 1):
        print(f'Задача {i}:', 'отменена' if task.cancelled() else 'завершена')
    assert cancelled == [1, 2] and completed == [3, 4, 5]
    print('cancel() запрашивает отмену задачи. При ближайшем await корутина обычно получает CancelledError.')


if __name__ == "__main__":
    print("\nЗадача 19")
    asyncio.run(main())


#20
async def worker_a(blocking):
    events.append('a: начало')
    print('worker_a: начало')
    if blocking:
        time.sleep(3)
    else:
        await asyncio.sleep(3)
    events.append('a: конец')
    print('worker_a: конец')
    return 'a'


async def worker_b(blocking):
    events.append('b: начало')
    print('worker_b: начало')
    if blocking:
        time.sleep(3)
    else:
        await asyncio.sleep(3)
    events.append('b: конец')
    print('worker_b: конец')
    return 'b'


async def main():
    global events
    for blocking in [True, False]:
        print('\ntime.sleep:' if blocking else '\nasyncio.sleep:')
        times = []
        for _ in range(3):
            events = []
            start = time.perf_counter()
            results = await asyncio.gather(worker_a(blocking), worker_b(blocking))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            assert results == ['a', 'b']
            if blocking:
                assert events == ['a: начало', 'a: конец', 'b: начало', 'b: конец']
            else:
                assert events[:2] == ['a: начало', 'b: начало']
            print('Порядок:', events)
            print(f'Общее время: {elapsed:.2f} сек.')
        print(f'Среднее время: {sum(times) / len(times):.2f} сек.')
    print('time.sleep блокирует поток событийного цикла. asyncio.sleep передаёт управление другим корутинам, поэтому время сокращается с 6 до 3 секунд.')


if __name__ == "__main__":
    print("\nЗадача 20")
    asyncio.run(main())


#21
def task(number):
    start = time.perf_counter() - zero
    time.sleep(2)
    end = time.perf_counter() - zero
    return number, start, end


def thread_task(number):
    results[number - 1] = task(number)


async def async_task(number):
    start = time.perf_counter() - zero
    await asyncio.sleep(2)
    end = time.perf_counter() - zero
    return number, start, end


async def async_main():
    return await asyncio.gather(*(async_task(i) for i in range(1, 11)))


def show_results():
    print('Задача | Начало | Конец')
    for number, start, end in results:
        print(f'{number:6} | {start:6.2f} | {end:5.2f}')
    print('Диаграмма:')
    for number, start, end in results:
        line = ' ' * round(start * 3) + '[' + '=' * round((end - start) * 3) + ']'
        print(f'{number:2}: {line:65} {start:.1f} - {end:.1f}')
    assert [r[0] for r in results] == list(range(1, 11))
    assert all(end - start >= 2 for number, start, end in results)


if __name__ == "__main__":
    print("\nЗадача 21")
    modes = ['Последовательно', 'threading', 'ThreadPoolExecutor', 'asyncio']
    averages = []
    for mode in modes:
        print(f'\n{mode}')
        times = []
        for _ in range(3):
            zero = time.perf_counter()
            if mode == 'Последовательно':
                results = [task(i) for i in range(1, 11)]
            elif mode == 'threading':
                results = [None] * 10
                threads = [threading.Thread(target=thread_task, args=(i,)) for i in range(1, 11)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
            elif mode == 'ThreadPoolExecutor':
                with ThreadPoolExecutor(max_workers=10) as pool:
                    results = list(pool.map(task, range(1, 11)))
            else:
                results = asyncio.run(async_main())
            elapsed = time.perf_counter() - zero
            times.append(elapsed)
            show_results()
            print(f'Общее время: {elapsed:.2f} сек.')
        averages.append(sum(times) / len(times))
    print('\nСпособ выполнения  | Среднее время')
    for mode, average in zip(modes, averages):
        print(f'{mode:19} | {average:.2f} сек.')
    print('Последовательный подход удобен для простых задач без необходимости конкуренции.')
    print('Thread подходит для блокирующих операций ввода-вывода, а пул потоков ограничивает число потоков и повторно их использует.')
    print('asyncio подходит для большого числа неблокирующих операций ожидания.')


#22
def calculate_cpu(number):
    total = 0
    for _ in range(3):
        for i in range(1, number + 1):
            total += i * i + i * i * i
    return total


def thread_worker(index, number, results):
    results[index] = calculate_cpu(number)


def process_worker(index, number, queue):
    queue.put((index, calculate_cpu(number)))


async def async_worker(number):
    return calculate_cpu(number)


async def async_main(numbers):
    return await asyncio.gather(*(async_worker(n) for n in numbers))


if __name__ == "__main__":
    print("\nЗадача 22")
    numbers = [400000, 500000, 600000, 700000]
    expected = [3 * (n * (n + 1) * (2 * n + 1) // 6 + (n * (n + 1) // 2) ** 2) for n in numbers]
    modes = ['Последовательно', 'threading', 'multiprocessing', 'asyncio']
    averages = []
    for mode in modes:
        print(f'\n{mode}')
        times = []
        for _ in range(3):
            start = time.perf_counter()
            if mode == 'Последовательно':
                results = [calculate_cpu(n) for n in numbers]
            elif mode == 'threading':
                results = [0] * 4
                threads = [threading.Thread(target=thread_worker, args=(i, n, results)) for i, n in enumerate(numbers)]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()
            elif mode == 'multiprocessing':
                results = [0] * 4
                queue = mp.Queue()
                processes = [mp.Process(target=process_worker, args=(i, n, queue)) for i, n in enumerate(numbers)]
                for process in processes:
                    process.start()
                for _ in processes:
                    index, result = queue.get()
                    results[index] = result
                for process in processes:
                    process.join()
                queue.close()
            else:
                results = asyncio.run(async_main(numbers))
            elapsed = time.perf_counter() - start
            times.append(elapsed)
            assert results == expected
            print(f'Результаты: {results}')
            print(f'Время: {elapsed:.3f} сек.')
        averages.append(sum(times) / len(times))
    print('\nСпособ выполнения | Среднее время')
    for mode, average in zip(modes, averages):
        print(f'{mode:18} | {average:.3f} сек.')
    print('Для CPU-bound задач подходят процессы: они могут использовать несколько ядер.')
    print('В обычном CPython потоки ограничены GIL при выполнении Python-кода. asyncio не распараллеливает такие вычисления.')
    print('Для I/O-bound задач обычно удобнее потоки или asyncio.')
