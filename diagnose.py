"""
diagnose.py
-----------
Run this BEFORE order_producer.py to check if Kafka is reachable.
Usage: python diagnose.py
"""

import socket
import subprocess
import sys

def check_port(host, port, timeout=5):
    try:
        sock = socket.create_connection((host, int(port)), timeout=timeout)
        sock.close()
        return True
    except Exception as e:
        return False, str(e)

def main():
    print("\n========== KAFKA CONNECTION DIAGNOSTIC ==========\n")

    # ── Read broker from config ───────────────────────────────
    try:
        import yaml
        with open("config.yaml", "r") as f:
            cfg = yaml.safe_load(f)
        broker = cfg["kafka"]["broker"]
    except Exception:
        broker = input("Enter your broker (host:port) → ").strip()

    print(f"  Broker from config : {broker}")

    if ":" not in broker:
        print("  ✖ ERROR: Broker format must be  host:port  e.g. localhost:9092")
        sys.exit(1)

    host, port = broker.rsplit(":", 1)
    print(f"  Host : {host}")
    print(f"  Port : {port}")

    # ── Check 1: DNS / IP reachable ───────────────────────────
    print(f"\n[1] Resolving host '{host}'...")
    try:
        ip = socket.gethostbyname(host)
        print(f"    ✔ Resolved → {ip}")
    except socket.gaierror as e:
        print(f"    ✖ Cannot resolve hostname: {e}")
        print("    FIX: Check your ngrok URL or EC2 IP in config.yaml")
        sys.exit(1)

    # ── Check 2: TCP port open ────────────────────────────────
    print(f"\n[2] Checking TCP connection to {host}:{port}...")
    result = check_port(host, port)
    if result is True:
        print(f"    ✔ Port {port} is OPEN and reachable")
    else:
        print(f"    ✖ Port {port} is NOT reachable")
        print(f"    Error: {result[1]}")
        print()

        if host == "localhost" or host == "127.0.0.1":
            print("    POSSIBLE FIXES for localhost:")
            print("      1. Is Docker running?  →  docker ps")
            print("      2. Is Kafka container up?  →  docker-compose up -d")
            print("      3. Is port 9092 exposed?  →  check docker-compose.yml")
        elif "ngrok" in host:
            print("    POSSIBLE FIXES for ngrok:")
            print("      1. Is ngrok still running in another terminal?")
            print("      2. Did the ngrok URL change? (changes on every restart)")
            print("      3. Copy the CURRENT URL from ngrok terminal output")
            print("      4. Update config.yaml with the new URL")
            print("      5. ngrok free plan: URL expires after ~2 hours")
        else:
            print("    POSSIBLE FIXES for EC2/remote host:")
            print(f"      1. Check EC2 security group — is port {port} open for your IP?")
            print("      2. Is Kafka running on EC2?  ssh in and run: docker ps")
            print("      3. Make sure KAFKA_ADVERTISED_LISTENERS uses EC2 public IP")
        sys.exit(1)

    # ── Check 3: Quick Kafka handshake ───────────────────────
    print(f"\n[3] Attempting Kafka connection...")
    try:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(
            bootstrap_servers=broker,
            request_timeout_ms=5000,
            api_version_auto_timeout_ms=5000,
        )
        topics = consumer.topics()
        consumer.close()
        print(f"    ✔ Kafka connected! Topics found: {topics if topics else '(none yet)'}")
    except Exception as e:
        print(f"    ✖ Kafka handshake failed: {e}")
        print("    Broker is reachable but Kafka is not responding correctly.")
        print("    FIX: Make sure Kafka container started properly:")
        print("      docker-compose down && docker-compose up -d")
        sys.exit(1)

    print("\n✔ ALL CHECKS PASSED — You can now run order_producer.py\n")

if __name__ == "__main__":
    main()
