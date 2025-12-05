# consumer_server.py  
import socket
import threading
import os
import xml.etree.ElementTree as ET
import time

HOST = '127.0.0.1'
PORT = 65432
BUFFER_SIZE = 10
XML_FOLDER = "xml_files"

if not os.path.exists(XML_FOLDER):
    os.makedirs(XML_FOLDER)


buffer = []  
mutex = threading.Semaphore(1)
empty = threading.Semaphore(BUFFER_SIZE)
full = threading.Semaphore(0)


REAL_STUDENTS = [
    {"name": "Mehluko Maziya",           "id": "202105137", "prog": "BSc in Information Technology"},
    {"name": "Mayibongwe Dlamini",       "id": "202102945", "prog": "BSc in Information Technology"},
    {"name": "Sibusiso Nkambule",        "id": "202204521", "prog": "BSc in Information Technology"},
    {"name": "Nokuthula Motsa",          "id": "202209876", "prog": "BSc Computer Science"},
    {"name": "Thandeka Shongwe",         "id": "202203214", "prog": "BSc in Information Technology"},
    {"name": "Bongani Vilakati",         "id": "202207892", "prog": "BSc Computer Science"},
    {"name": "Lungile Mabuza",           "id": "202206543", "prog": "BSc in Information Technology"},
    {"name": "Zandile Hlophe",           "id": "202208901", "prog": "BSc Computer Science"},
    {"name": "Siphelele Dlamini",        "id": "202202345", "prog": "BSc in Information Technology"},
    {"name": "Nomvula Gamedze",          "id": "202205678", "prog": "BSc Computer Science"},
    {"name": "Musa Maseko",              "id": "202204321", "prog": "BSc in Information Technology"},
    {"name": "Thandi Zwane",             "id": "202209012", "prog": "BSc Computer Science"},
    {"name": "Sabelo Kunene",            "id": "202207654", "prog": "BSc in Information Technology"},
    {"name": "Dumsile Simelane",         "id": "202203987", "prog": "BSc Computer Science"},
    {"name": "Philile Tsabedze",         "id": "202206789", "prog": "BSc in Information Technology"},
    {"name": "Mduduzi Nxumalo",          "id": "202208234", "prog": "BSc Computer Science"},
    {"name": "Ntokozo Matsebula",        "id": "202205432", "prog": "BSc in Information Technology"},
    {"name": "Lindiwe Ndlangamandla",    "id": "202202109", "prog": "BSc Computer Science"},
    {"name": "MEHLUKO MAZIYA (2)",       "id": "202205137", "prog": "BSc in Information Technology"},
    {"name": "MAYIBONGWE DLAMINI II",    "id": "202202945", "prog": "BSc Computer Science"}
]

def parse_xml(filename):
    path = os.path.join(XML_FOLDER, filename)
    if not os.path.exists(path):
        return None
    try:
        tree = ET.parse(path)
        root = tree.getroot()
        name = root.find("Name").text
        sid = root.find("StudentID").text
        prog = root.find("Programme").text
        courses = {}
        for c in root.find("Courses"):
            courses[c.find("Code").text] = int(c.find("Mark").text)
        return {"name": name, "id": sid, "programme": prog, "courses": courses}
    except Exception as e:
        print(f"[ERROR] Parsing {filename}: {e}")
        return None

def handle_client(conn, addr):
    print(f"[SERVER] Producer connected from {addr}")
    try:
        while True:
            data = conn.recv(1024).decode('utf-8', errors='ignore')
            if not data or "DONE" in data:
                break
            try:
                file_num = int(data.strip())
            except:
                continue

            conn.send(b"READY")
            
           
            xml_content = ""
            while True:
                chunk = conn.recv(4096).decode('utf-8', errors='ignore')
                if not chunk or "<END>" in chunk:
                    xml_content += chunk.replace("<END>", "")
                    break
                xml_content += chunk

            
            filename = f"student{file_num}.xml"
            with open(os.path.join(XML_FOLDER, filename), "w", encoding="utf-8") as f:
                f.write(xml_content)

            
            empty.acquire()
            mutex.acquire()
            buffer.append(file_num)
            expected_name = REAL_STUDENTS[file_num-1]["name"]
            print(f"[SERVER] Received {filename} → {expected_name} ({REAL_STUDENTS[file_num-1]['id']}) | Buffer: {len(buffer)}/10")
            mutex.release()
            full.release()

    except Exception as e:
        print(f"[SERVER] Client error: {e}")
    finally:
        conn.close()

def consumer_worker():
    processed = 0
    while processed < 20:
        full.acquire()
        mutex.acquire()
        if not buffer:
            mutex.release()
            full.release()
            time.sleep(0.1)
            continue
        file_num = buffer.pop(0)
        mutex.release()
        empty.release()

        filename = f"student{file_num}.xml"
        student = parse_xml(filename)

        if student:
            marks = list(student["courses"].values())
            avg = sum(marks) / len(marks)
            status = "PASS" if avg >= 50 else "FAIL"

            print("\n" + "="*80)
            print(f"CONSUMED: {filename}")
            print(f"Name       : {student['name']}")
            print(f"Student ID : {student['id']}")
            print(f"Programme  : {student['programme']}")
            print("Courses & Marks:")
            for code, mark in student["courses"].items():
                print(f"   → {code}: {mark}")
            print(f"Average    : {avg:.2f}% → {status}")
            print("="*80 + "\n")

    
            try:
                os.remove(os.path.join(XML_FOLDER, filename))
                print(f"[SERVER] Deleted {filename}\n")
            except:
                pass
            processed += 1
        else:
            print(f"[SERVER] Failed to parse {filename}")
            empty.release()

    print("CONSUMER: ALL 20 STUDENTS PROCESSED SUCCESSFULLY!")

def start_server():
    consumer_thread = threading.Thread(target=consumer_worker, daemon=True)
    consumer_thread.start()

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((HOST, PORT))
        s.listen()
        print(f"[SERVER] Listening on {HOST}:{PORT}")
        print(f"XML files saved in: {os.path.abspath(XML_FOLDER)}\n")
        
        while True:
            conn, addr = s.accept()
            threading.Thread(target=handle_client, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    print("="*80)
    print("   CONSUMER-SERVER (SOCKET VERSION) – MEHLUKO MAZIYA & MAYIBONGWE DLAMINI")
    print("   UNIVERSITY OF ESWATINI – CSC411 MINI PROJECT")
    print("="*80)
    start_server()