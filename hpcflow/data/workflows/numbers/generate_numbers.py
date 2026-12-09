def generate_numbers(demo_start, demo_step, demo_count):
    if demo_count < 1:
        raise ValueError("demo_count must be positive")
    return {"demo_numbers": [demo_start + demo_step * i for i in range(demo_count)]}
