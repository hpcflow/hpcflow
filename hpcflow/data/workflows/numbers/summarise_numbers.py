def summarise_numbers(demo_squared_numbers):
    mean_square = sum(demo_squared_numbers) / len(demo_squared_numbers)
    print(f"Mean square: {mean_square}")
    return {"demo_mean_square": mean_square}
