"""Mô phỏng nhà hàng nhiều đầu bếp bằng threading và Queue."""

import os
import queue
import random
import sys
import threading
import time
from datetime import datetime


SAMPLE_MENU = [
    "Kem Thủy Tạ",
    "Kem Hồ Gươm",
    "Bánh tôm",
    "Chả cá Hà Nội",
    "Phở bò",
    "Bún chả",
    "Nem rán",
    "Gỏi cuốn",
    "Cá chiên sốt",
    "Chè sen",
]


def read_positive_int(prompt, suggestion):
    """Đọc số nguyên dương; giá trị gợi ý giúp người dùng chọn nhanh."""
    while True:
        value = input(f"{prompt} (gợi ý {suggestion}): ").strip()
        if not value:
            print("Vui lòng không để trống.")
            continue
        try:
            number = int(value)
        except ValueError:
            print("Vui lòng nhập một số nguyên.")
            continue
        if number <= 0:
            print("Số nhập vào phải lớn hơn 0.")
            continue
        return number


def create_dishes(dish_count):
    """Tạo danh sách món với thời gian nấu ngẫu nhiên từ 1 đến 5 giây."""
    return [
        {
            "id": f"M{index:02d}",
            "name": random.choice(SAMPLE_MENU),
            "cook_time": random.randint(1, 5),
        }
        for index in range(1, dish_count + 1)
    ]


def print_dish_table(dishes, log_lock):
    """In danh sách món trước khi các đầu bếp bắt đầu làm việc."""
    with log_lock:
        print("\nDanh sách món ăn:")
        print(f"{'Mã món':<10} {'Tên món':<24} {'Thời gian nấu':>15}")
        print("-" * 52)
        for dish in dishes:
            print(
                f"{dish['id']:<10} {dish['name']:<24} "
                f"{dish['cook_time']:>12} giây"
            )
        print()


def chef_worker(
    chef_name, task_queue, statistics, stats_lock, log_lock, log_file
):
    """Lấy món FIFO từ Queue; Lock chỉ bảo vệ thống kê và I/O, không khóa lúc nấu."""
    while True:
        try:
            dish = task_queue.get_nowait()
        except queue.Empty:
            break

        with log_lock:
            print(
                f"{chef_name} đang nấu món {dish['name']} "
                f"({dish['id']}) trong {dish['cook_time']} giây..."
            )

        started_at = datetime.now()
        start_counter = time.perf_counter()
        try:
            # Không giữ khóa trong lúc sleep để các đầu bếp có thể nấu song song.
            time.sleep(dish["cook_time"])
        finally:
            ended_at = datetime.now()
            duration = time.perf_counter() - start_counter
            task_queue.task_done()

        record = (
            f"Mã món: {dish['id']} | Tên món: {dish['name']} | "
            f"Đầu bếp: {chef_name} | "
            f"Bắt đầu: {started_at.isoformat(timespec='microseconds')} | "
            f"Kết thúc: {ended_at.isoformat(timespec='microseconds')} | "
            f"Thời gian thực tế: {duration:.2f} giây"
        )

        with stats_lock:
            chef_stats = statistics[chef_name]
            chef_stats["count"] += 1
            chef_stats["total_time"] += duration
            chef_stats["dishes"].append(dish["id"])

        with log_lock:
            print(f"{chef_name} đã hoàn thành món {dish['name']} ({dish['id']})!")
            log_file.write(record + "\n")
            log_file.flush()


def print_statistics(statistics, elapsed_time, log_lock):
    """In tổng hợp số món và thời gian nấu của từng đầu bếp."""
    with log_lock:
        print("\nThống kê đầu bếp:")
        print(
            f"{'Tên đầu bếp':<16} {'Số món':>8} "
            f"{'Tổng thời gian':>18}  Danh sách món"
        )
        print("-" * 76)
        for chef_name, chef_stats in statistics.items():
            dishes = ", ".join(chef_stats["dishes"]) or "—"
            print(
                f"{chef_name:<16} {chef_stats['count']:>8} "
                f"{chef_stats['total_time']:>14.2f} giây  {dishes}"
            )
        print(f"\nTổng thời gian chạy thực tế: {elapsed_time:.2f} giây")


def run_simulation(chef_count, dish_count, log_path=None):
    """Chạy mô phỏng, ghi nhật ký UTF-8 và trả về thống kê để tiện kiểm thử."""
    if chef_count <= 0 or dish_count <= 0:
        raise ValueError("Số đầu bếp và số món phải lớn hơn 0.")

    if log_path is None:
        script_directory = os.path.dirname(os.path.abspath(__file__))
        log_path = os.path.join(script_directory, "restaurant_log.txt")

    dishes = create_dishes(dish_count)
    task_queue = queue.Queue()
    for dish in dishes:
        task_queue.put(dish)

    # Mỗi đầu bếp có sẵn thống kê, kể cả khi không nhận được món nào.
    statistics = {
        f"Đầu bếp {index}": {"count": 0, "total_time": 0.0, "dishes": []}
        for index in range(1, chef_count + 1)
    }
    stats_lock = threading.Lock()
    log_lock = threading.Lock()
    print_dish_table(dishes, log_lock)

    with open(log_path, "w", encoding="utf-8") as log_file:
        log_file.write("Nhật ký chế biến món ăn - Nhà hàng Thủy Tạ\n")
        log_file.write("=" * 72 + "\n")
        threads = [
            threading.Thread(
                target=chef_worker,
                args=(
                    chef_name,
                    task_queue,
                    statistics,
                    stats_lock,
                    log_lock,
                    log_file,
                ),
                name=chef_name,
            )
            for chef_name in statistics
        ]

        started = time.perf_counter()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        elapsed_time = time.perf_counter() - started

    with log_lock:
        print("\nTất cả các món ăn đã được chế biến xong!")
    print_statistics(statistics, elapsed_time, log_lock)
    return statistics, elapsed_time


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    print("Mô phỏng Nhà hàng Thủy Tạ (Hồ Gươm)")
    chef_count = read_positive_int("Nhập số lượng đầu bếp", "3")
    dish_count = read_positive_int("Nhập số lượng món ăn", "10–20")
    run_simulation(chef_count, dish_count)


if __name__ == "__main__":
    main()
