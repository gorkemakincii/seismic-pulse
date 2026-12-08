"""pytest: py/ araçlarının birim testleri (çevrimdışı; Docker/Flink/Kafka/HDFS gerekmez).

py/ dizini sys.path'e eklenir. Kursun paketini (course-assets-v1/) isteyen testler paket açılmamışsa atlanır.
"""
import os
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
PY = os.path.join(ROOT, "py")
if PY not in sys.path:
    sys.path.insert(0, PY)
