"""Synthetic data generator for e-commerce clickstream and orders."""
import json, random, uuid
from datetime import datetime, timedelta
from pathlib import Path
import click
from faker import Faker

fake = Faker()
CATEGORIES = ["Electronics > Phones > Smartphones", "Electronics > Laptops > Gaming",
    "Clothing > Men > Shirts", "Clothing > Women > Dresses",
    "Home > Kitchen > Appliances", "Sports > Running > Shoes",
    "Books > Technical > Programming", "Home > Furniture > Beds"]
EVENT_TYPES = ["page_view", "product_view", "add_to_cart", "remove_from_cart",
               "begin_checkout", "purchase", "search", "filter_applied"]
USER_AGENTS = ["Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)",
    "Mozilla/5.0 (Linux; Android 14; Pixel 8)",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0)"]
REFERRERS = ["google.com", "facebook.com", "direct", "email", "instagram.com"]

def generate_users(num_users):
    """Generate user profiles."""
    return [{"user_id": str(uuid.uuid4()), "email": fake.email(),
             "country": fake.country_code(), "city": fake.city(),
             "signup_date": fake.date_between("-2y", "today").isoformat(),
             "tier": random.choices(["free","premium","enterprise"], weights=[70,25,5])[0]}
            for _ in range(num_users)]

def generate_clickstream(users, num_events, start_date):
    """Generate clickstream with skewed user distribution (power law)."""
    events = []
    end_date = start_date + timedelta(days=30)
    power_users = users[:len(users)//10]
    regular_users = users[len(users)//10:]
    for _ in range(num_events):
        user = random.choice(power_users) if random.random() < 0.6 else random.choice(regular_users)
        et = random.choices(EVENT_TYPES, weights=[35,25,15,5,8,5,5,2])[0]
        events.append({"event_id": str(uuid.uuid4()), "user_id": user["user_id"],
            "event_type": et, "event_timestamp": fake.date_time_between(start_date, end_date).isoformat(),
            "session_id": str(uuid.uuid4()), "referrer": random.choice(REFERRERS),
            "user_agent": random.choice(USER_AGENTS), "country": user["country"],
            "product_id": f"PROD-{random.randint(1000,9999)}" if "product" in et or "cart" in et else None,
            "category": random.choice(CATEGORIES) if et in ["product_view","add_to_cart"] else None,
            "price": round(random.uniform(5,500),2) if et in ["add_to_cart","purchase"] else None})
    return sorted(events, key=lambda x: x["event_timestamp"])

def generate_orders(users, num_orders, start_date):
    """Generate order records with line items."""
    orders = []
    end_date = start_date + timedelta(days=30)
    for _ in range(num_orders):
        user = random.choice(users)
        n = random.choices([1,2,3,4,5], weights=[40,30,15,10,5])[0]
        items, total = [], 0.0
        for _ in range(n):
            p, q = round(random.uniform(5,500),2), random.randint(1,3)
            items.append({"product_id": f"PROD-{random.randint(1000,9999)}", "category": random.choice(CATEGORIES), "price": p, "quantity": q})
            total += p * q
        orders.append({"order_id": str(uuid.uuid4()), "user_id": user["user_id"],
            "order_timestamp": fake.date_time_between(start_date, end_date).isoformat(),
            "status": random.choices(["completed","pending","cancelled","refunded"], weights=[75,10,10,5])[0],
            "items": items, "total_amount": round(total,2),
            "payment_method": random.choice(["credit_card","paypal","apple_pay","crypto"]),
            "shipping_country": user["country"]})
    return sorted(orders, key=lambda x: x["order_timestamp"])

@click.command()
@click.option("--output-dir", default="./data")
@click.option("--num-users", default=10000)
@click.option("--num-events", default=1000000)
@click.option("--num-orders", default=100000)
def main(output_dir, num_users, num_events, num_orders):
    """Generate synthetic e-commerce data."""
    p = Path(output_dir)
    p.mkdir(parents=True, exist_ok=True)
    users = generate_users(num_users)
    json.dump(users, open(p/"users.json","w"), indent=2)
    start = datetime.now() - timedelta(days=30)
    events = generate_clickstream(users, num_events, start)
    with open(p/"clickstream.json","w") as f:
        for e in events: f.write(json.dumps(e)+"\n")
    orders = generate_orders(users, num_orders, start)
    with open(p/"orders.json","w") as f:
        for o in orders: f.write(json.dumps(o)+"\n")
    print(f"Generated data in {p}/")

if __name__ == "__main__":
    main()
