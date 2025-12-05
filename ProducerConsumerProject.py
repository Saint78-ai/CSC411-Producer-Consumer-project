
# ProducerConsumerProject.py
import os
import threading
import time
import random
import xml.etree.ElementTree as ET
from xml.dom import minidom
import queue

# ============== CONFIGURATION ==============
SHARED_FOLDER = "shared_folder"
BUFFER_SIZE = 10
TOTAL_STUDENTS = 20

if not os.path.exists(SHARED_FOLDER):
    os.makedirs(SHARED_FOLDER)


          

programmes = ["BSc in Information Technology", "BSc Computer Science"]
courses = ["CSC411", "CSC461", "CSC421", "CSC493", "CSC371", "CSC432", "CSC433"]


MY_NAME      = "Mehluko Maziya"
MY_ID        = "202105137"
PARTNER_NAME = "Mayibongwe Dlamini"
PARTNER_ID   = "202102945"


REAL_STUDENTS = [
    {"name": MY_NAME,                "id": MY_ID,        "prog": "BSc in Information Technology"},
    {"name": PARTNER_NAME,           "id": PARTNER_ID,   "prog": "BSc Computer Science"},
    {"name": "Sibusiso Nkambule",    "id": "202204521",  "prog": "BSc in Information Technology"},
    {"name": "Nokuthula Motsa",      "id": "202209876",  "prog": "BSc Computer Science"},
    {"name": "Thandeka Shongwe",     "id": "202203214",  "prog": "BSc in Information Technology"},
    {"name": "Bongani Vilakati",     "id": "202207892",  "prog": "BSc Computer Science"},
    {"name": "Lungile Mabuza",       "id": "202206543",  "prog": "BSc in Information Technology"},
    {"name": "Zandile Hlophe",       "id": "202208901",  "prog": "BSc Computer Science"},
    {"name": "Siphelele Dlamini",    "id": "202202345",  "prog": "BSc in Information Technology"},
    {"name": "Nomvula Gamedze",      "id": "202205678",  "prog": "BSc Computer Science"},
    {"name": MY_NAME + " (Repeat)",  "id": MY_ID,        "prog": "BSc in Information Technology"},
    {"name": PARTNER_NAME + " II",   "id": PARTNER_ID,   "prog": "BSc Computer Science"},
    {"name": "Musa Maseko",          "id": "202204321",  "prog": "BSc in Information Technology"},
    {"name": "Thandi Zwane",         "id": "202209012",  "prog": "BSc Computer Science"},
    {"name": "Sabelo Kunene",        "id": "202207654",  "prog": "BSc in Information Technology"},
    {"name": "Dumsile Simelane",     "id": "202203987",  "prog": "BSc Computer Science"},
    {"name": "Philile Tsabedze",     "id": "202206789",  "prog": "BSc in Information Technology"},
    {"name": "Mduduzi Nxumalo",      "id": "202208234",  "prog": "BSc Computer Science"},
    {"name": "Ntokozo Matsebula",    "id": "202205432",  "prog": "BSc in Information Technology"},
    {"name": "Lindiwe Ndlangamandla","id": "202202109",  "prog": "BSc Computer Science"}
]

  



while len(REAL_STUDENTS) < 20:
    REAL_STUDENTS.append(REAL_STUDENTS[len(REAL_STUDENTS) % 2])  

def generate_student_data(file_number):
    student_info = REAL_STUDENTS[file_number - 1]  
    
    num_courses = random.randint(4, 7)
    selected_courses = random.sample(courses, num_courses)
    course_marks = {c: random.randint(45, 95) for c in selected_courses}  
    
    return {
        "name": student_info["name"],
        "id": student_info["id"],
        "programme": student_info["prog"],
        "courses": course_marks,
        "file": file_number
    }

def create_xml(data, filename):
    root = ET.Element("Student")
    ET.SubElement(root, "Name").text = data["name"]
    ET.SubElement(root, "StudentID").text = data["id"]
    ET.SubElement(root, "Programme").text = data["programme"]
    courses_el = ET.SubElement(root, "Courses")
    for code, mark in data["courses"].items():
        c = ET.SubElement(courses_el, "Course")
        ET.SubElement(c, "Code").text = code
        ET.SubElement(c, "Mark").text = str(mark)
    
    xml_str = minidom.parseString(ET.tostring(root)).toprettyxml(indent="  ")
    path = os.path.join(SHARED_FOLDER, filename)
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(xml_str.splitlines()[1:])) 

def parse_xml(filename):
    path = os.path.join(SHARED_FOLDER, filename)
    if not os.path.exists(path):
        return None
    tree = ET.parse(path)
    root = tree.getroot()
    name = root.find("Name").text
    sid = root.find("StudentID").text
    prog = root.find("Programme").text
    marks = {}
    for c in root.find("Courses"):
        marks[c.find("Code").text] = int(c.find("Mark").text)
    return {"name": name, "id": sid, "programme": prog, "courses": marks}


buffer = queue.Queue(maxsize=BUFFER_SIZE)
empty = threading.Semaphore(BUFFER_SIZE)
full = threading.Semaphore(0)
mutex = threading.Semaphore(1)
producer_done = False


def producer():
    global producer_done
    for i in range(1, TOTAL_STUDENTS + 1):
        empty.acquire()
        mutex.acquire()
        
        data = generate_student_data(i)
        create_xml(data, f"student{i}.xml")
        print(f"PRODUCER: Created student{i}.xml")
        buffer.put(i)
        
        mutex.release()
        full.release()
        time.sleep(random.uniform(0.3, 1.5))
    
    producer_done = True
    print("PRODUCER: Finished all students")

def consumer():
    processed = 0
    while processed < TOTAL_STUDENTS:
        full.acquire()
        mutex.acquire()
        
        if buffer.empty():
            mutex.release()
            full.release()
            time.sleep(0.1)
            continue
            
        file_num = buffer.get()
        mutex.release()
        empty.release()
        
        filename = f"student{file_num}.xml"
        student = parse_xml(filename)
        
        if student:
            marks = list(student["courses"].values())
            avg = sum(marks) / len(marks)
            status = "PASS" if avg >= 50 else "FAIL"
            
            print("\n" + "="*70)
            print(f"CONSUMED: {filename}")
            print(f"Name      : {student['name']}")
            print(f"Student ID: {student['id']}")
            print(f"Programme : {student['programme']}")
            print("Courses:")
            for c, m in student["courses"].items():
                print(f"  → {c}: {m}")
            print(f"Average   : {avg:.2f}% → {status}")
            print("="*70)
            
            os.remove(os.path.join(SHARED_FOLDER, filename))
            print(f"CONSUMER: Deleted {filename}\n")
            
            processed += 1
        else:
            empty.release()  

    print("CONSUMER: All students processed. Goodbye!")


if __name__ == "__main__":
    print("Starting Producer-Consumer Problem (University of Eswatini - CSC411)")
    print(f"Shared folder: {os.path.abspath(SHARED_FOLDER)}\n")
    
    t1 = threading.Thread(target=producer, daemon=True)
    t2 = threading.Thread(target=consumer)
    
    t1.start()
    t2.start()
    
    t2.join()  
    print("\nProgram completed successfully!")