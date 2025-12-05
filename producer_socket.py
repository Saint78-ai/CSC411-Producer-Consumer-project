# producer_socket.py 
import socket
import time
import random
import xml.etree.ElementTree as ET
from xml.dom import minidom

HOST = '127.0.0.1'
PORT = 65432
TOTAL_STUDENTS = 20

MY_NAME       = "Mehluko Maziya"
MY_ID         = "202105137"
PARTNER_NAME  = "Mayibongwe Dlamini"
PARTNER_ID    = "202102945"

REAL_STUDENTS = [
    {"name": MY_NAME,               "id": MY_ID,        "prog": "BSc in Information Technology"},
    {"name": PARTNER_NAME,          "id": PARTNER_ID,   "prog": "BSc in Information Technology"},
    {"name": "Sibusiso Nkambule",   "id": "202204521",  "prog": "BSc in Information Technology"},
    {"name": "Nokuthula Motsa",     "id": "202209876",  "prog": "BSc Computer Science"},
    {"name": "Thandeka Shongwe",    "id": "202203214",  "prog": "BSc in Information Technology"},
    {"name": "Bongani Vilakati",    "id": "202207892",  "prog": "BSc Computer Science"},
    {"name": "Lungile Mabuza",      "id": "202206543",  "prog": "BSc in Information Technology"},
    {"name": "Zandile Hlophe",      "id": "202208901",  "prog": "BSc Computer Science"},
    {"name": "Siphelele Dlamini",   "id": "202202345",  "prog": "BSc in Information Technology"},
    {"name": "Nomvula Gamedze",     "id": "202205678",  "prog": "BSc Computer Science"},
    {"name": "Musa Maseko",         "id": "202204321",  "prog": "BSc in Information Technology"},
    {"name": "Thandi Zwane",        "id": "202209012",  "prog": "BSc Computer Science"},
    {"name": "Sabelo Kunene",       "id": "202207654",  "prog": "BSc in Information Technology"},
    {"name": "Dumsile Simelane",    "id": "202203987",  "prog": "BSc Computer Science"},
    {"name": "Philile Tsabedze",    "id": "202206789",  "prog": "BSc in Information Technology"},
    {"name": "Mduduzi Nxumalo",     "id": "202208234",  "prog": "BSc Computer Science"},
    {"name": "Ntokozo Matsebula",   "id": "202205432",  "prog": "BSc in Information Technology"},
    {"name": "Lindiwe Ndlangamandla","id": "202202109", "prog": "BSc Computer Science"},
    {"name": MY_NAME + " (2)",      "id": MY_ID,        "prog": "BSc in Information Technology"},
    {"name": PARTNER_NAME + " II",  "id": PARTNER_ID,   "prog": "BSc Computer Science"}
]

courses = ["CSC411", "CSC461", "CSC421", "CSC493", "CSC371", "CSC432", "CSC433"]

def generate_student(file_num):
    student = REAL_STUDENTS[file_num - 1]   
    
    num_c = random.randint(4, 7)
    selected = random.sample(courses, num_c)
    marks = {c: random.randint(38, 98) for c in selected}

    root = ET.Element("Student")
    ET.SubElement(root, "Name").text = student["name"]
    ET.SubElement(root, "StudentID").text = student["id"]
    ET.SubElement(root, "Programme").text = student["prog"]
    
    courses_el = ET.SubElement(root, "Courses")
    for code, mark in marks.items():
        c = ET.SubElement(courses_el, "Course")
        ET.SubElement(c, "Code").text = code
        ET.SubElement(c, "Mark").text = str(mark)

    pretty_xml = minidom.parseString(ET.tostring(root)).toprettyxml(indent="  ")
    clean_xml = "\n".join(pretty_xml.splitlines()[1:])
    
    return f"student{file_num}.xml", clean_xml

def producer():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        while True:
            try:
                s.connect((HOST, PORT))
                break
            except:
                print("[PRODUCER] Waiting for server to start...")
                time.sleep(2)
        
        print(f"[PRODUCER] Connected to server! Sending {TOTAL_STUDENTS} students...\n")
        
        for i in range(1, TOTAL_STUDENTS + 1):
            filename, xml_content = generate_student(i)
            

            s.sendall(str(i).encode())
            s.recv(1024)  
            
          
            s.sendall(xml_content.encode('utf-8'))
            s.sendall(b"<END>")
            
            print(f"Sent → {filename} | {REAL_STUDENTS[i-1]['name']} ({REAL_STUDENTS[i-1]['id']})")
            time.sleep(random.uniform(0.6, 1.8))
        
        s.sendall(b"DONE")
        print("\n[PRODUCER] All 20 students sent successfully!")

if __name__ == "__main__":
    print("="*70)
    print("   PRODUCER-CLIENT (SOCKET VERSION) – Mehluko & Mayibongwe")
    print("="*70)
    producer()