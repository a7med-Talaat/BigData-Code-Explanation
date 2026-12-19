// Exact line-by-line guide data for all 5 Python files in Smart Energy Grid Project.
// Each section holds real line numbers, exact code, and simple paragraph explanations (EN + AR).

window.CODE_FILES = [
  {
    id: "data_fetch",
    name: "data_fetch.py",
    lines: 183,
    roleEn: "Downloads real UK electricity grid data (30d CSV + 24h JSONL)",
    roleAr: "تحميل بيانات شبكة الكهرباء الحقيقية من بريطانيا",
    summaryEn:
      "This file is the data collector of our project. It connects to the free UK Carbon Intensity API (no login or API key needed) and downloads real half-hourly electricity readings. It has two modes: historical mode saves 30 days of readings into one CSV file for Spark SQL, and stream mode saves the last 24 hours as small JSONL files so Spark Structured Streaming can read them like live events.",
    summaryAr:
      "الملف ده هو المسؤول عن تجميع البيانات في المشروع. بيتصل بموقع رسمي مجاني في بريطانيا (UK Carbon Intensity API) من غير حساب ولا API key، وينزّل قراءات حقيقية للكهرباء كل نص ساعة. فيه وضعين: وضع البيانات التاريخية (historical) بيحفظ آخر 30 يوم في ملف CSV واحد عشان Spark SQL يشتغل عليه، ووضع البث المباشر (stream) بيحفظ آخر 24 ساعة في ملفات JSONL صغيرة عشان Spark Structured Streaming يقراها كأنها أحداث لحظية.",
    sections: [
      {
        start: 1,
        titleEn: "Imports & Basic Setup",
        titleAr: "استيراد المكتبات والإعدادات الأساسية",
        code: `import argparse
import csv
import json
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path`,
        en: "These lines import built-in Python tools so we do not need to install extra libraries. argparse reads options from the command line, csv writes spreadsheet files, json reads web API data and writes JSONL files, time lets us pause between live requests, urllib.request downloads data from the internet, datetime handles dates and hours in UTC, and Path makes creating folders and file paths clean and easy.",
        ar: "السطور دي بتستورد مكتبات جاهزة جوه بايثون نفسها من غير ما نحتاج نثبّت حاجة زيادة. argparse بتقرأ الأوامر اللي بنكتبها في التيرمنال، csv بتكتب ملفات الجداول، json بتتعامل مع بيانات الإنترنت وملفات JSONL، time بتخلينا نستنى ثواني بين الطلبات في الوضع المباشر، urllib.request بتنزّل البيانات من الموقع، datetime بتحسب التواريخ والساعات بتوقيت UTC، و Path بتسهّل التعامل مع أسماء المجلدات والملفات."
      },
      {
        start: 9,
        titleEn: "Website URL, Fuel Names & CSV Columns",
        titleAr: "رابط الموقع وأسماء الوقود وأعمدة الملف",
        code: `API_URL = "https://api.carbonintensity.org.uk"
FUELS = ["biomass", "coal", "imports", "gas", "nuclear", "other", "hydro", "solar", "wind"]
COLUMNS = [
    "event_time",
    "slot_end",
    "region_id",
    "region_name",
    "dno_region",
    "intensity_forecast",
    "intensity_index",
    "biomass_pct",
    "coal_pct",
    "imports_pct",
    "gas_pct",
    "nuclear_pct",
    "other_pct",
    "hydro_pct",
    "solar_pct",
    "wind_pct",
    "run_id",
]`,
        en: "Here we store three fixed constants at the top of the file so they are easy to read and reuse. API_URL is the free UK energy website we download from. FUELS lists the 9 electricity sources returned by the website (such as wind, solar, gas, and nuclear). COLUMNS defines the exact header order for the saved CSV file, ending with run_id so every row knows which pipeline run it belongs to.",
        ar: "هنا بنحفظ 3 ثوابت في أول الملف عشان يبقوا واضحين وسهل نستخدمهم في أي مكان تحت. API_URL هو رابط موقع الكهرباء البريطاني المجاني. FUELS فيها أسماء الـ 9 مصادر للطاقة اللي الموقع بيرجعهم زي الرياح والشمس والغاز والنووي. أما COLUMNS فهي بتحدد أسماء وترتيب أعمدة ملف الـ CSV اللي هنحفظه، وآخر عمود هو run_id عشان كل صف يكون معروف هو تبع أنهي تشغيلة بالظبط."
      },
      {
        start: 32,
        titleEn: "Helper: Download JSON from the Web",
        titleAr: "دالة مساعدة: تحميل JSON من الإنترنت",
        code: `def download_json(url):
    """Download JSON data from a web URL."""
    request = urllib.request.Request(url, headers={"User-Agent": "SmartEnergyStudentProject/1.0"})
    with urllib.request.urlopen(request, timeout=20) as response:
        text = response.read().decode("utf-8")
    return json.loads(text)`,
        en: "This small helper function opens any web address and returns the JSON response as a normal Python dictionary. It adds a polite User-Agent header describing our student project, waits at most 20 seconds so the script never hangs forever if the network is slow, decodes the raw bytes into readable UTF-8 text, and converts that text into Python objects with json.loads.",
        ar: "الدالة الصغيرة دي بتفتح أي رابط ويب وبترجّع بيانات الـ JSON كقاموس بايثون عادي. بتضيف Header باسم User-Agent عشان تعرّف الموقع إن ده مشروع طلابي، وبتستنى بحد أقصى 20 ثانية عشان السكربت ما يعلّقش لو النت بطيء، وبعدين بتحوّل البيانات الخام لنص مقروء بصيغة UTF-8، وفي الآخر json.loads بتحوّل النص لبيانات نقدر نتعامل معاها بسهولة في بايثون."
      },
      {
        start: 40,
        titleEn: "Helper: Format Dates for the API",
        titleAr: "دالة مساعدة: تنسيق التاريخ والوقت للموقع",
        code: `def format_time(dt):
    """Convert a Python datetime into the format the API wants."""
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%MZ")`,
        en: "The UK API only accepts timestamps written in one exact UTC style like 2026-12-19T12:00Z. This one-line helper forces any datetime object into UTC timezone and formats it into that exact text pattern so every URL we build works reliably.",
        ar: "الموقع البريطاني مش بيقبل التاريخ غير بصيغة واحدة محددة بتوقيت UTC زي 2026-12-19T12:00Z. الدالة البسيطة دي بتضمن إن أي وقت ندخّله يتحول لتوقيت UTC ويتكتب بالشكل المطلوب بالظبط، عشان كل الروابط اللي بنبنيها تشتغل من غير أخطاء."
      },
      {
        start: 45,
        titleEn: "Helper: Flatten One 30-Minute API Slot into Rows",
        titleAr: "دالة مساعدة: تحويل كل فترة نص ساعة إلى صفوف بسيطة",
        code: `def turn_slot_into_rows(slot, run_id):
    """Turn one 30-minute API time slot into a simple list of flat rows."""
    rows = []
    start_time = slot.get("from", "")
    end_time = slot.get("to", "")

    for region in slot.get("regions", []):
        # Put fuel percentages into a simple dictionary (example: {"wind": 55.0})
        fuel_values = {}
        for item in region.get("generationmix", []):
            fuel_values[item["fuel"]] = item.get("perc", 0.0)

        intensity = region.get("intensity", {})
        row = {
            "event_time": start_time,
            "slot_end": end_time,
            "region_id": region.get("regionid"),
            "region_name": region.get("shortname", ""),
            "dno_region": region.get("dnoregion", ""),
            "intensity_forecast": intensity.get("forecast"),
            "intensity_index": intensity.get("index", ""),
            "run_id": run_id,
        }

        for fuel in FUELS:
            row[f"{fuel}_pct"] = fuel_values.get(fuel, 0.0)

        rows.append(row)

    return rows`,
        en: "The API returns nested JSON where one 30-minute slot contains many regions, and each region contains a nested list of fuels. Spark SQL prefers flat table rows, so this function loops over every region inside the slot, pulls each fuel percentage into a simple dictionary, builds one flat row dictionary containing the time, region details, carbon intensity, run_id, and all 9 fuel percentage columns, and returns the finished list of rows.",
        ar: "الموقع بيرجع بيانات متداخلة (nested JSON)، يعني كل فترة نص ساعة جواها مناطق كتير، وكل منطقة جواها قائمة بمصادر الوقود. لكن Spark SQL بيفضّل الجداول المسطّحة البسيطة (صفوف وأعمدة). عشان كده الدالة دي بتلفّ على كل منطقة جوه الفترة، بتجمع نسب الوقود في قاموس صغير، وبعدين بتكوّن صف واحد واضح فيه الوقت، واسم ورقم المنطقة، وقيمة الكربون، و run_id، وأعمدة الـ 9 مصادر للطاقة، وبترجّع قائمة الصفوف جاهزة للحفظ."
      },
      {
        start: 77,
        titleEn: "Download 30 Days of Historical Data into CSV",
        titleAr: "تحميل آخر 30 يوم من البيانات التاريخية وحفظها في CSV",
        code: `def save_historical_csv(data_dir, run_id, days):
    """Download past days of data in 14-day chunks and save them into one CSV file."""
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    end_time = now - timedelta(hours=24)    # leave the last 24 hours for streaming
    start_time = end_time - timedelta(days=days)

    # The API allows under 14 days per request, so we download in simple 13-day chunks
    all_rows = []
    seen_keys = set()
    chunk_start = start_time
    while chunk_start < end_time:
        chunk_end = min(chunk_start + timedelta(days=13), end_time)
        url = f"{API_URL}/regional/intensity/{format_time(chunk_start)}/{format_time(chunk_end)}"
        print(f"Downloading historical chunk: {url}")
        slots = download_json(url).get("data", [])

        for slot in slots:
            for row in turn_slot_into_rows(slot, run_id):
                # Avoid duplicate boundary rows between chunks
                key = (row["event_time"], row["region_id"])
                if key not in seen_keys:
                    seen_keys.add(key)
                    all_rows.append(row)

        chunk_start = chunk_end

    raw_folder = data_dir / "raw"
    raw_folder.mkdir(parents=True, exist_ok=True)
    csv_path = raw_folder / f"energy_historical_{run_id}.csv"

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"Saved {len(all_rows)} rows ({days} days) -> {csv_path}")`,
        en: "This function builds the historical dataset for Spark SQL. It stops 24 hours before now so the newest 24 hours stay reserved for streaming without overlapping. Because the API rejects single requests of 14 days or more, a simple while loop downloads the history in 13-day chunks. It uses a seen_keys set to skip duplicate rows sitting on chunk borders. Finally, it creates the data/raw folder if missing and writes every collected row into one CSV file named with the shared run_id.",
        ar: "الدالة دي بتجهّز البيانات التاريخية عشان Spark SQL. بتقف قبل الوقت الحالي بـ 24 ساعة عشان تسيب آخر يوم كامل للبث المباشر (streaming) من غير ما البيانات تتكرر بينهم. وبما إن الموقع بيرفض أي طلب فيه 14 يوم أو أكتر مرة واحدة، بنستخدم while loop بسيطة بتنزّل البيانات على أجزاء كل جزء 13 يوم. كمان بنستخدم seen_keys عشان نتأكد إن مفيش صف يتكرر على حدود كل جزئين. وفي الآخر بتعمل مجلد data/raw لو مش موجود، وبتكتب كل الصفوف في ملف CSV واحد اسمه فيه الـ run_id المشترك."
      },
      {
        start: 115,
        titleEn: "Helper: Safely Write One JSONL Batch File",
        titleAr: "دالة مساعدة: حفظ ملف JSONL بشكل آمن",
        code: `def write_jsonl_file(path, rows):
    """Save rows as JSON Lines (one JSON object per line)."""
    temp_path = path.with_suffix(".jsonl.tmp")
    with open(temp_path, "w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row) + "\\n")
    temp_path.replace(path)`,
        en: "JSON Lines means storing one complete JSON object on each line of a text file, which makes streaming very easy to read. Notice that we write into a temporary .tmp file first and then rename it to .jsonl at the very end. That prevents Spark Structured Streaming from accidentally reading a half-written file while Python is still saving it.",
        ar: "صيغة JSON Lines معناها إن كل سطر في الملف بيكون عبارة عن JSON object كامل لوحده، وده بيخلي القراءة في الـ streaming سهلة جدًا. والذكي هنا إننا بنكتب الأول في ملف مؤقت آخره .tmp، ولما الكتابة تخلص تمامًا بنغيّر اسمه لـ .jsonl. الحركة دي بتمنع Spark من إنه يقرا ملف لسه نص مكتوب وهو بيتحفظ."
      },
      {
        start: 124,
        titleEn: "Download Recent Stream Batch Files (Replay or Live)",
        titleAr: "تحميل بيانات البث المباشر وتقسيمها لملفات صغيرة",
        code: `def save_stream_files(data_dir, run_id, hours, live_batches, interval):
    """Download recent data and split it into small .jsonl batch files."""
    stream_folder = data_dir / "stream" / run_id
    stream_folder.mkdir(parents=True, exist_ok=True)

    # Remove old batch files for this run_id so re-runs stay clean
    for old_file in stream_folder.glob("batch_*.jsonl"):
        old_file.unlink()

    # Optional live mode: fetch the current reading repeatedly
    if live_batches > 0:
        for number in range(1, live_batches + 1):
            print(f"Downloading live batch {number}/{live_batches}...")
            slots = download_json(f"{API_URL}/regional").get("data", [])
            rows = []
            for slot in slots:
                rows.extend(turn_slot_into_rows(slot, run_id))
            write_jsonl_file(stream_folder / f"batch_{number:03d}.jsonl", rows)
            if number < live_batches and interval > 0:
                time.sleep(interval)
        print(f"Saved {live_batches} live batch files -> {stream_folder}")
        return

    # Default mode: download the last few hours and save 1 file per 30-minute slot
    end_time = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_time = end_time - timedelta(hours=hours)
    url = f"{API_URL}/regional/intensity/{format_time(start_time)}/{format_time(end_time)}"
    print(f"Downloading stream replay data: {url}")
    slots = download_json(url).get("data", [])

    total_events = 0
    for number, slot in enumerate(slots, start=1):
        rows = turn_slot_into_rows(slot, run_id)
        write_jsonl_file(stream_folder / f"batch_{number:03d}.jsonl", rows)
        total_events += len(rows)

    print(f"Saved {len(slots)} files ({total_events} events) -> {stream_folder}")`,
        en: "This function prepares the streaming folder data/stream/<run_id> and deletes any old batch files first so re-running stays clean. If you pass --live-batches greater than 0, it repeatedly asks the API for the live reading every few seconds. In normal mode (used by Airflow), it downloads the last 24 hours and saves each 30-minute time slot as its own numbered file (batch_001.jsonl, batch_002.jsonl, ...), giving Spark Structured Streaming 49 chronological micro-batches to consume.",
        ar: "الدالة دي بتجهّز مجلد البث data/stream/<run_id> وبتمسح أي ملفات قديمة لنفس الـ run_id عشان التشغيل الجديد يكون نضيف. لو شغلتها بـ live_batches أكبر من صفر، بتدخل في وضع لايف وتسحب القراءة الحالية كل شوية ثواني. أما في الوضع العادي (اللي Airflow بيستخدمه)، فبتنزّل آخر 24 ساعة وتحفظ كل فترة نص ساعة في ملف لوحده بالترتيب (batch_001.jsonl, batch_002.jsonl...) عشان Spark Streaming يقرأهم كدفعات ورا بعض."
      },
      {
        start: 163,
        titleEn: "Command-Line Arguments & Program Entry Point",
        titleAr: "قراءة الأوامر وتشغيل البرنامج",
        code: `def main():
    parser = argparse.ArgumentParser(description="Download real UK electricity grid data")
    parser.add_argument("--mode", choices=["historical", "stream"], required=True)
    parser.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("run_%Y%m%d"))
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument("--live-batches", type=int, default=0)
    parser.add_argument("--interval", type=int, default=10)
    args = parser.parse_args()

    data_dir = Path(args.data_dir)
    if args.mode == "historical":
        days = max(1, args.days)
        save_historical_csv(data_dir, args.run_id, days)
    else:
        save_stream_files(data_dir, args.run_id, args.hours, args.live_batches, args.interval)


if __name__ == "__main__":
    main()`,
        en: "main() reads the command-line flags passed by you or Airflow (like --mode, --run-id, --days, and --hours). If --mode is historical, it calls save_historical_csv; otherwise it calls save_stream_files. The final if __name__ == '__main__' line ensures main() runs only when we execute this script directly.",
        ar: "دالة main بتقرأ الاختيارات اللي بنبعتها من التيرمنال أو من Airflow زي mode و run-id و days و hours. لو mode قيمته historical بتشغّل دالة تحميل البيانات التاريخية، ولو stream بتشغّل دالة تحميل ملفات البث. وآخر سطرين بيضمنوا إن main تشتغل بس لما ننفّذ الملف ده بشكل مباشر."
      }
    ]
  },

  {
    id: "batch_sql",
    name: "batch_sql.py",
    lines: 201,
    roleEn: "Spark SQL cleaning, 3 business questions, and stats.json",
    roleAr: "تنظيف البيانات بـ Spark SQL والإجابة عن 3 أسئلة بيزنس",
    summaryEn:
      "This script is the Detective stage (Spark SQL). It reads the raw CSV downloaded by data_fetch.py, cleans dates and numbers, removes the 4 national summary regions (IDs 15–18) so nothing is double-counted, removes duplicates, answers 3 meaningful business questions, saves everything as fast Parquet files, and publishes stats.json for the ML and Streaming stages.",
    summaryAr:
      "الملف ده هو مرحلة المحقّق (Spark SQL). بيقرا ملف الـ CSV الخام اللي جابه data_fetch.py، بينضّف التواريخ والأرقام، بيشيل الـ 4 مناطق المجمّعة (أرقام 15 لـ 18) عشان ما نعدّش نفس البيانات مرتين، بيشيل التكرار، بيجاوب على 3 أسئلة بيزنس مهمة، بيحفظ النواتج بصيغة Parquet السريعة، وبيعمل ملف stats.json اللي بيسلّم المعلومات لمرحلة الـ ML والـ Streaming.",
    sections: [
      {
        start: 1,
        titleEn: "Imports & Explicit CSV Schema",
        titleAr: "استيراد المكتبات وتحديد شكل الأعمدة (Schema)",
        code: `import argparse
import json
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import types as T

# Tell Spark the exact column types so it reads the CSV faster
RAW_SCHEMA = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("slot_end", T.StringType()),
    T.StructField("region_id", T.IntegerType()),
    T.StructField("region_name", T.StringType()),
    T.StructField("dno_region", T.StringType()),
    T.StructField("intensity_forecast", T.DoubleType()),
    T.StructField("intensity_index", T.StringType()),
    T.StructField("biomass_pct", T.DoubleType()),
    T.StructField("coal_pct", T.DoubleType()),
    T.StructField("imports_pct", T.DoubleType()),
    T.StructField("gas_pct", T.DoubleType()),
    T.StructField("nuclear_pct", T.DoubleType()),
    T.StructField("other_pct", T.DoubleType()),
    T.StructField("hydro_pct", T.DoubleType()),
    T.StructField("solar_pct", T.DoubleType()),
    T.StructField("wind_pct", T.DoubleType()),
    T.StructField("run_id", T.StringType()),
])`,
        en: "We import SparkSession (the main doorway to Spark) and types (T) to define exact column data types. Writing RAW_SCHEMA manually is a smart Big Data best practice because Spark does not waste an extra pass scanning the whole CSV just to guess column types — making Spark UI cleaner and faster.",
        ar: "هنا بنستورد SparkSession (البوابة الرئيسية لتشغيل Spark) و types عشان نعرّف نوع كل عمود بدقة (نص، رقم صحيح، رقم عشري). كتابة RAW_SCHEMA بإيدنا خطوة مهمة جدًا في الـ Big Data عشان Spark ما يضطرش يقرا الملف مرتين عشان يخمّن الأنواع، وده بيخلي الشغل أسرع وأوضح في الـ Spark UI."
      },
      {
        start: 31,
        titleEn: "Read Arguments & Start Spark Session",
        titleAr: "قراءة الإعدادات وتشغيل Spark",
        code: `def main():
    # Read --run-id and --data-dir from the command line
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--data-dir", default="/opt/project/data")
    args = parser.parse_args()

    run_id = args.run_id
    data_dir = Path(args.data_dir)
    csv_file = data_dir / "raw" / f"energy_historical_{run_id}.csv"
    event_log_dir = os.getenv("SPARK_EVENT_LOG_DIR", "/opt/project/spark-events")

    # Start Spark and save logs for the Spark History Server UI
    spark = (
        SparkSession.builder
        .appName(f"SmartEnergy-BatchSQL-{run_id}")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{event_log_dir}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")`,
        en: "We read run_id and data_dir, build the exact path to the raw CSV created by data_fetch.py, and launch Spark in local[*] mode (using all CPU cores in the container). We set shuffle.partitions to 4 so local jobs stay fast and easy to read in Spark UI, keep timestamps in UTC, and enable eventLog so the completed job shows up on the Spark History Server (:18080). setLogLevel('WARN') hides noisy info spam.",
        ar: "بنقرأ run_id و data_dir عشان نعرف مكان ملف الـ CSV اللي عمله data_fetch.py، وبعدين بنشغّل Spark على وضع local[*] يعني باستخدام كل أنوية المعالج المتاحة. خلينا عدد shuffle.partitions بـ 4 عشان الشغل الصغير يكون سريع وواضح في Spark UI، وثبّتنا التوقيت على UTC، وشغّلنا eventLog عشان تفاصيل التشغيل تتحفظ وتظهر في Spark History Server على بورت 18080. وآخر سطر بيقلّل رسائل اللوج الكتير المزعجة."
      },
      {
        start: 56,
        titleEn: "Step 1: Load Raw CSV as a SQL View",
        titleAr: "الخطوة 1: تحميل الـ CSV كجدول SQL مؤقت",
        code: `    try:
        # ---- 1. Load raw CSV data ----
        raw_df = spark.read.option("header", "true").schema(RAW_SCHEMA).csv(str(csv_file))
        raw_rows = raw_df.count()
        raw_df.createOrReplaceTempView("raw_data")`,
        en: "We load the CSV file using our explicit RAW_SCHEMA and tell Spark the first line is a header row. raw_df.count() counts how many raw rows arrived so we can report how many rows were cleaned out. createOrReplaceTempView('raw_data') gives the DataFrame a SQL table name so we can query it with normal SQL SELECT commands.",
        ar: "هنا بنقرا ملف الـ CSV باستخدام RAW_SCHEMA وبنقول لـ Spark إن أول سطر هو أسماء الأعمدة. raw_df.count() بتعد الصفوف الخام عشان نعرف في الآخر شلنا كام صف في التنظيف. و createOrReplaceTempView بتدي الجدول اسم raw_data عشان نقدر نكتب عليه أوامر SQL عادية."
      },
      {
        start: 62,
        titleEn: "Step 2: Parse Dates & Filter Out Summary Regions",
        titleAr: "الخطوة 2: تصليح التواريخ وحذف المناطق المجمّعة (15–18)",
        code: `        # ---- 2. Clean text, fix timestamps, and drop summary regions (15..18) ----
        parsed_df = spark.sql("""
            SELECT
                TO_TIMESTAMP(TRIM(event_time), "yyyy-MM-dd'T'HH:mm'Z'") AS event_ts,
                region_id,
                TRIM(region_name) AS region_name,
                intensity_forecast,
                LOWER(TRIM(intensity_index)) AS intensity_index,
                COALESCE(biomass_pct, 0) AS biomass_pct,
                COALESCE(coal_pct, 0) AS coal_pct,
                COALESCE(imports_pct, 0) AS imports_pct,
                COALESCE(gas_pct, 0) AS gas_pct,
                COALESCE(nuclear_pct, 0) AS nuclear_pct,
                COALESCE(hydro_pct, 0) AS hydro_pct,
                COALESCE(solar_pct, 0) AS solar_pct,
                COALESCE(wind_pct, 0) AS wind_pct
            FROM raw_data
            WHERE region_id BETWEEN 1 AND 14
              AND intensity_forecast >= 0
        """)
        parsed_df.createOrReplaceTempView("parsed_data")`,
        en: "This SQL query turns text timestamps into real Spark timestamp objects, trims extra spaces, lowercases intensity_index, and replaces any empty (NULL) fuel percentages with 0 using COALESCE. Most importantly, WHERE region_id BETWEEN 1 AND 14 removes IDs 15–18 (England, Scotland, Wales, GB totals) so our averages are never double-counted, and drops any negative intensity values.",
        ar: "استعلام الـ SQL ده بيحوّل الوقت من نص عادي لتاريخ/وقت حقيقي، بيشيل المسافات الزيادة، بيخلّي كلمة intensity_index حروف صغيرة، وبيستبدل أي نسبة وقود فاضية (NULL) بصفر باستخدام COALESCE. وأهم حاجة إن WHERE region_id BETWEEN 1 AND 14 بتشيل المناطق المجمّعة 15 لـ 18 (إنجلترا، اسكتلندا، ويلز، وبريطانيا كلها) عشان ما نحسبش نفس الأرقام مرتين، وكمان بتشيل أي قراءة كربون سالبة."
      },
      {
        start: 84,
        titleEn: "Step 3: Add Helper Columns, Deduplicate & Save Parquet",
        titleAr: "الخطوة 3: إضافة أعمدة مساعدة وإزالة التكرار وحفظ Parquet",
        code: `        # ---- 3. Add helpful columns and remove duplicate (time + region) rows ----
        clean_df = spark.sql(f"""
            SELECT
                event_ts,
                HOUR(event_ts) AS reading_hour,
                CASE WHEN DAYOFWEEK(event_ts) IN (1, 7) THEN 1 ELSE 0 END AS is_weekend,
                region_id,
                region_name,
                intensity_forecast,
                intensity_index,
                biomass_pct,
                coal_pct,
                imports_pct,
                gas_pct,
                nuclear_pct,
                hydro_pct,
                solar_pct,
                wind_pct,
                ROUND(wind_pct + solar_pct + hydro_pct, 2) AS renewable_pct,
                ROUND(gas_pct + coal_pct, 2) AS fossil_pct,
                CASE WHEN intensity_index IN ('high', 'very high') THEN 1 ELSE 0 END AS is_high_carbon,
                '{run_id}' AS run_id
            FROM (
                SELECT *, ROW_NUMBER() OVER (
                    PARTITION BY event_ts, region_id ORDER BY intensity_forecast DESC
                ) AS row_num
                FROM parsed_data
                WHERE event_ts IS NOT NULL
            )
            WHERE row_num = 1
        """).cache()

        clean_rows = clean_df.count()
        clean_path = data_dir / "curated" / "clean_readings" / f"run_id={run_id}"
        clean_df.write.mode("overwrite").parquet(str(clean_path))
        clean_df.createOrReplaceTempView("clean_data")
        print(f"[Batch SQL] Raw rows: {raw_rows} | Clean rows: {clean_rows} | Removed: {raw_rows - clean_rows}")`,
        en: "Here we create useful columns for analytics and ML: reading_hour (0–23), is_weekend (1 on Saturday/Sunday), renewable_pct (wind + solar + hydro), fossil_pct (gas + coal), and our ML target label is_high_carbon (1 if high or very high). The inner ROW_NUMBER() removes any duplicate readings for the same time and region by keeping only row_num = 1. We call .cache() so Spark keeps this clean table in memory while answering the 3 questions below, then save it as Parquet.",
        ar: "هنا بنعمل أعمدة جديدة مفيدة للتحليل وللموديل: reading_hour (الساعة من 0 لـ 23)، و is_weekend (1 لو سبت أو حد)، و renewable_pct (مجموع الرياح والشمس والميه)، و fossil_pct (مجموع الغاز والفحم)، والهدف اللي هنعلّم الموديل يتوقعه is_high_carbon (1 لو الكربون high أو very high). واستخدمنا ROW_NUMBER() جوه عشان نشيل أي صف متكرر لنفس الوقت والمنطقة ونسيب صف واحد بس. وبعدين عملنا .cache() عشان Spark يحتفظ بالجدول النضيف في الذاكرة للـ 3 أسئلة الجايين، وحفظناه بصيغة Parquet."
      },
      {
        start: 122,
        titleEn: "Step 4: Answer 3 Business Questions",
        titleAr: "الخطوة 4: الإجابة عن 3 أسئلة بيزنس وحفظ النتائج",
        code: `        # ---- 4. Answer 3 business questions ----
        analytics_dir = data_dir / "curated" / "analytics"

        # Question 1: Which regions are cleanest vs dirtiest?
        region_df = spark.sql("""
            SELECT
                region_id,
                region_name,
                ROUND(AVG(intensity_forecast), 1) AS avg_intensity,
                ROUND(PERCENTILE_APPROX(intensity_forecast, 0.95), 1) AS p95_intensity,
                ROUND(AVG(renewable_pct), 1) AS avg_renewable_pct,
                ROUND(AVG(is_high_carbon) * 100, 1) AS high_carbon_pct
            FROM clean_data
            GROUP BY region_id, region_name
            ORDER BY avg_intensity DESC
        """)
        region_df.write.mode("overwrite").parquet(str(analytics_dir / "region_summary" / f"run_id={run_id}"))
        print("\\n--- Q1: Cleanest vs Dirtiest Regions ---")
        region_df.show(14, truncate=False)

        # Question 2: Which hours of the day are highest carbon?
        hourly_df = spark.sql("""
            SELECT
                reading_hour,
                ROUND(AVG(intensity_forecast), 1) AS avg_intensity,
                ROUND(AVG(wind_pct), 1) AS avg_wind_pct,
                ROUND(AVG(solar_pct), 1) AS avg_solar_pct,
                ROUND(AVG(gas_pct), 1) AS avg_gas_pct
            FROM clean_data
            GROUP BY reading_hour
            ORDER BY reading_hour
        """)
        hourly_df.write.mode("overwrite").parquet(str(analytics_dir / "hourly_profile" / f"run_id={run_id}"))
        print("--- Q2: Carbon Intensity by Hour (UTC) ---")
        hourly_df.show(24, truncate=False)

        # Question 3: How does fuel mix change with carbon level?
        fuel_df = spark.sql("""
            SELECT
                intensity_index,
                COUNT(*) AS readings,
                ROUND(AVG(intensity_forecast), 1) AS avg_intensity,
                ROUND(AVG(renewable_pct), 1) AS avg_renewable_pct,
                ROUND(AVG(fossil_pct), 1) AS avg_fossil_pct
            FROM clean_data
            GROUP BY intensity_index
            ORDER BY avg_intensity DESC
        """)
        fuel_df.write.mode("overwrite").parquet(str(analytics_dir / "fuel_impact" / f"run_id={run_id}"))
        print("--- Q3: Fuel Mix by Carbon Level ---")
        fuel_df.show(10, truncate=False)`,
        en: "We run three clear GROUP BY queries on clean_data. Question 1 compares all 14 UK regions (finding average carbon intensity, the 95th percentile limit p95_intensity, renewable share, and how often each region is high-carbon). Question 2 groups by reading_hour (0–23 UTC) to find peak dirty hours vs clean wind-powered hours. Question 3 groups by intensity_index to prove how renewable vs fossil shares drive carbon level. Every result is saved as Parquet and printed nicely.",
        ar: "هنا بننفّذ 3 استعلامات SQL واضحة بـ GROUP BY على clean_data. السؤال الأول بيقارن الـ 14 منطقة (متوسط الكربون، وحد الـ 95% اللي اسمه p95_intensity، ونسبة الطاقة المتجددة، ونسبة مرات الكربون العالي). السؤال الثاني بيجمّع حسب الساعة عشان نعرف أنهي ساعات في اليوم أنضف وأنهي ساعات أعلى كربون. السؤال الثالث بيجمّع حسب مستوى الكربون عشان يثبت إزاي زيادة الوقود الأحفوري بترفع الكربون. وكل جدول بيتحفظ بصيغة Parquet وبيطبع في الشاشة."
      },
      {
        start: 174,
        titleEn: "Step 5: Save Shared stats.json & Stop Spark",
        titleAr: "الخطوة 5: حفظ ملف stats.json المشترك وإغلاق Spark",
        code: `        # ---- 5. Save stats.json for ml_model.py and streaming.py ----
        region_thresholds = {}
        for row in region_df.collect():
            region_thresholds[row["region_name"]] = {
                "avg_intensity": float(row["avg_intensity"]),
                "p95_intensity": float(row["p95_intensity"]),
                "avg_renewable_pct": float(row["avg_renewable_pct"]),
            }

        stats = {
            "run_id": run_id,
            "raw_rows": raw_rows,
            "clean_rows": clean_rows,
            "clean_readings_path": str(clean_path),
            "region_thresholds": region_thresholds,
        }

        stats_file = data_dir / "shared" / run_id / "stats.json"
        stats_file.parent.mkdir(parents=True, exist_ok=True)
        stats_file.write_text(json.dumps(stats, indent=2), encoding="utf-8")
        print(f"Saved stats.json -> {stats_file}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()`,
        en: "This final block creates the glue connecting our pipeline. It collects the 14 small summary rows into a Python dictionary mapping each region name to its avg_intensity, p95_intensity, and avg_renewable_pct. Then it saves stats.json containing run_id, row counts, clean_readings_path (read by ml_model.py), and region_thresholds (read by streaming.py). The finally block always stops Spark cleanly even if an error happens.",
        ar: "الجزء الأخير ده هو الحلقة اللي بتربط مراحل المشروع ببعض. بنجمع نتايج الـ 14 منطقة في قاموس فيه لكل منطقة المتوسط بتاعها وحد الـ p95 ونسبة المتجدد، وبعدين بنحفظهم جوه ملف stats.json مع run_id ومسار البيانات النضيفة clean_readings_path (عشان ml_model.py يقراه) و region_thresholds (عشان streaming.py يستخدمه). و finally بتضمن إن Spark يقفل بشكل سليم في كل الأحوال."
      }
    ]
  },

  {
    id: "ml_model",
    name: "ml_model.py",
    lines: 149,
    roleEn: "Spark ML comparing Logistic Regression vs Random Forest",
    roleAr: "تدريب ومقارنة موديلين Spark ML وحفظ الأفضل",
    summaryEn:
      "This script is the Fortune Teller stage (Spark ML). It reads stats.json from batch_sql.py to find the clean table, splits the data 80/20 into train and test sets, trains and compares Logistic Regression vs Random Forest to predict is_high_carbon, saves the winning PipelineModel so streaming.py can reuse it live, writes batch predictions as Parquet, and adds the model path back into stats.json.",
    summaryAr:
      "الملف ده هو مرحلة التنبؤ (Spark ML). بيقرا stats.json اللي عمله batch_sql.py عشان يلاقي البيانات النضيفة، بيقسمها 80% للتدريب و20% للاختبار، بيدرّب موديلين (Logistic Regression و Random Forest) عشان يتوقعوا is_high_carbon، بيختار الفايز ويحفظه عشان streaming.py يستخدمه مباشر، بيكتب التوقعات بصيغة Parquet، وبيحدّث نفس stats.json بمكان الموديل.",
    sections: [
      {
        start: 1,
        titleEn: "Imports",
        titleAr: "استيراد مكتبات Spark ML",
        code: `import argparse
import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F`,
        en: "We import Spark ML's building blocks: Pipeline chains preprocessing and model steps together, LogisticRegression and RandomForestClassifier are the two competing models, BinaryClassificationEvaluator scores how well they separate low vs high carbon, StringIndexer / OneHotEncoder / VectorAssembler turn raw columns into numbers ML understands, and vector_to_array lets us pull the probability percentage cleanly.",
        ar: "بنستورد أدوات Spark ML: Pipeline بتوصل خطوات التجهيز والموديل مع بعض، LogisticRegression و RandomForestClassifier هما الموديلين اللي هنقارن بينهم، BinaryClassificationEvaluator بتقيس جودة التوقع، و StringIndexer و OneHotEncoder و VectorAssembler بيحوّلوا الأعمدة لأرقام يفهمها الموديل، و vector_to_array بتطلع رقم الاحتمال بسهولة."
      },
      {
        start: 15,
        titleEn: "Step 1: Read stats.json & Start Spark",
        titleAr: "الخطوة 1: قراءة stats.json وتشغيل Spark",
        code: `def main():
    # Read --run-id and --data-dir from the command line
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--data-dir", default="/opt/project/data")
    args = parser.parse_args()

    run_id = args.run_id
    data_dir = Path(args.data_dir)
    event_log_dir = os.getenv("SPARK_EVENT_LOG_DIR", "/opt/project/spark-events")

    # ---- 1. Read stats.json created by batch_sql.py ----
    stats_file = data_dir / "shared" / run_id / "stats.json"
    stats = json.loads(stats_file.read_text(encoding="utf-8"))

    # Start Spark and save logs for the Spark History Server UI
    spark = (
        SparkSession.builder
        .appName(f"SmartEnergy-ML-{run_id}")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{event_log_dir}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")`,
        en: "First we open stats.json for the current run_id so we read the exact clean_readings_path produced by batch_sql.py — proving the stages are connected. Then we launch Spark with a clear appName (SmartEnergy-ML-<run_id>) and enable eventLog so the ML training jobs appear on the Spark History Server (:18080).",
        ar: "أول حاجة بنفتح ملف stats.json بتاع نفس الـ run_id عشان ناخد مسار البيانات النضيفة من batch_sql.py وده اللي بيأكد إن المراحل متوصلة ببعض. بعدين بنشغّل Spark باسم واضح (SmartEnergy-ML) ونفعّل eventLog عشان نشوف تفاصيل التدريب في Spark History Server."
      },
      {
        start: 42,
        titleEn: "Step 2 & 3: Load Data, Split 80/20 & Prepare Features",
        titleAr: "الخطوة 2 و 3: تحميل البيانات وتقسيمها وتجهيز الميزات",
        code: `    try:
        # ---- 2. Load clean data and split 80% train / 20% test ----
        df = spark.read.parquet(stats["clean_readings_path"]).cache()
        train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

        # ---- 3. Prepare input features (exclude gas, coal & forecast) ----
        region_to_number = StringIndexer(
            inputCol="region_name", outputCol="region_idx", handleInvalid="keep"
        )
        region_to_vector = OneHotEncoder(
            inputCol="region_idx", outputCol="region_vec"
        )
        combine_features = VectorAssembler(
            inputCols=[
                "region_vec",
                "reading_hour",
                "is_weekend",
                "wind_pct",
                "solar_pct",
                "hydro_pct",
                "nuclear_pct",
                "biomass_pct",
                "imports_pct",
            ],
            outputCol="features",
        )`,
        en: "We load the clean Parquet table, cache it in memory, and split it randomly: 80% to train the models and 20% hidden to test them fairly (seed=42 makes results repeatable). Then we build 3 feature steps: StringIndexer gives each region name a number (handleInvalid='keep' prevents crashes if a new region shows up later in streaming), OneHotEncoder turns that number into binary flags so Spark does not treat region IDs as sizes, and VectorAssembler packs all 9 chosen features into one column named features. We exclude intensity_forecast, gas_pct, and coal_pct so we do not cheat directly with the answer.",
        ar: "بنحمّل جدول Parquet النضيف ونعمله cache في الذاكرة، وبعدين نقسمه 80% للتدريب و20% للاختبار (seed=42 بتخلي النتيجة ثابتة لو عدنا التشغيل). وبعدين بنجهّز 3 خطوات لتحويل الأعمدة لأرقام: StringIndexer بتحوّل اسم المنطقة لرقم (و handleInvalid='keep' بتحمي البرنامج لو ظهرت منطقة جديدة في البث المباشر)، OneHotEncoder بتحوّل الرقم لمتجه أصفار ووحايد، و VectorAssembler بتجمع الـ 9 أعمدة في عمود واحد اسمه features. استبعدنا intensity_forecast و gas_pct و coal_pct عشان الموديل ما يغشش الإجابة مباشرة."
      },
      {
        start: 69,
        titleEn: "Step 4: Train & Compare Two Models",
        titleAr: "الخطوة 4: تدريب ومقارنة موديلين واختيار الأفضل",
        code: `        # ---- 4. Train and compare 2 models using AUC-ROC ----
        evaluator = BinaryClassificationEvaluator(
            labelCol="is_high_carbon", metricName="areaUnderROC"
        )

        # Model A: Logistic Regression
        lr = LogisticRegression(
            labelCol="is_high_carbon", featuresCol="features", maxIter=30
        )
        lr_pipeline = Pipeline(stages=[region_to_number, region_to_vector, combine_features, lr])
        lr_model = lr_pipeline.fit(train_df)
        lr_score = round(float(evaluator.evaluate(lr_model.transform(test_df))), 4)
        print(f"[ML] Logistic Regression AUC-ROC: {lr_score}")

        # Model B: Random Forest
        rf = RandomForestClassifier(
            labelCol="is_high_carbon", featuresCol="features", numTrees=30, maxDepth=6, seed=42
        )
        rf_pipeline = Pipeline(stages=[region_to_number, region_to_vector, combine_features, rf])
        rf_model = rf_pipeline.fit(train_df)
        rf_score = round(float(evaluator.evaluate(rf_model.transform(test_df))), 4)
        print(f"[ML] Random Forest AUC-ROC:       {rf_score}")

        # Pick the winner
        if lr_score >= rf_score:
            best_name = "logistic_regression"
            best_model = lr_model
            best_score = lr_score
        else:
            best_name = "random_forest"
            best_model = rf_model
            best_score = rf_score

        print(f"[ML] Winner: {best_name} (AUC-ROC = {best_score})")`,
        en: "We create an evaluator measuring AUC-ROC (from 0.5 random guessing up to 1.0 perfect). Then we build and train Model A (Logistic Regression, max 30 iterations) and Model B (Random Forest, 30 decision trees up to depth 6), test both on the unseen 20% test_df, print both scores, and use a simple if/else to pick the winner.",
        ar: "بنعمل مقياس تقييم اسمه AUC-ROC (بيقيس الدقة من 0.5 تخمين عشوائي لحد 1.0 مثالي). بعدين بنبني وندرّب الموديل الأول (Logistic Regression بـ 30 محاولة) والموديل الثاني (Random Forest بـ 30 شجرة بعمق 6)، وبنختبر الاتنين على الـ 20% اختبار اللي ما شافوهاش قبل كده. في الآخر جملة if/else بسيطة بتختار الموديل الأعلى في النتيجة."
      },
      {
        start: 104,
        titleEn: "Step 5: Save Winning Model & Batch Predictions",
        titleAr: "الخطوة 5: حفظ الموديل الفايز وتوقعات البيانات التاريخية",
        code: `        # ---- 5. Save the winning model for streaming.py ----
        model_path = data_dir / "models" / f"run_id={run_id}" / "grid_risk_model"
        best_model.write().overwrite().save(str(model_path))

        # Save predictions for all historical rows as Parquet
        predictions_path = data_dir / "curated" / "ml_predictions" / f"run_id={run_id}"
        predictions_df = (
            best_model.transform(df)
            .withColumn("high_carbon_prob", F.round(vector_to_array("probability")[1], 4))
            .select(
                "event_ts",
                "region_name",
                "intensity_forecast",
                "intensity_index",
                "is_high_carbon",
                "high_carbon_prob",
                "prediction",
                "run_id",
            )
        )
        predictions_df.write.mode("overwrite").parquet(str(predictions_path))`,
        en: "We save the entire winning PipelineModel (including StringIndexer, OneHotEncoder, VectorAssembler, and the classifier weights) to data/models/run_id=<run_id>/grid_risk_model so streaming.py can apply the exact same transformations on live data without retraining. Then we score every historical row, extract the high-carbon probability (index [1]), and save the results to Parquet.",
        ar: "بنحفظ الـ PipelineModel الفايز بالكامل (شامل خطوات تجهيز الأعمدة والموديل نفسه) جوه مجلد data/models/ عشان streaming.py يقدر يعيد استخدامه مباشرة من غير إعادة تدريب. وبعدين بنطبّقه على كل البيانات التاريخية، نطلّع احتمال إن الكربون يكون عالي (عنصر [1])، ونحفظ التوقعات في ملف Parquet."
      },
      {
        start: 126,
        titleEn: "Step 6: Update stats.json & Stop Spark",
        titleAr: "الخطوة 6: تحديث stats.json وإغلاق Spark",
        code: `        # ---- 6. Update stats.json so streaming.py knows where the model is ----
        stats["ml"] = {
            "best_model": best_name,
            "auc_roc": best_score,
            "all_scores": {
                "logistic_regression": lr_score,
                "random_forest": rf_score,
            },
            "risk_threshold": 0.5,
            "model_path": str(model_path),
            "predictions_path": str(predictions_path),
        }
        stats_file.write_text(json.dumps(stats, indent=2), encoding="utf-8")

        print(f"[ML] Saved model -> {model_path}")
        print(f"[ML] Saved predictions -> {predictions_path}")
        print(f"[ML] Updated stats.json -> {stats_file}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()`,
        en: "Finally, we attach an 'ml' section onto the existing stats.json containing the winning model name, both AUC-ROC scores, the alert probability threshold (0.5), and the exact model_path and predictions_path. When streaming.py starts next, it simply reads stats.json to find everything automatically.",
        ar: "في الآخر بنضيف جزء جديد اسمه ml جوه نفس ملف stats.json فيه اسم الموديل الفايز، ودرجات الموديلين، وعتبة التنبيه (0.5)، ومسار الموديل والتوقعات. وكده لما streaming.py يشتغل بعد كده بياخد كل اللي محتاجه من stats.json أوتوماتيك."
      }
    ]
  },

  {
    id: "streaming",
    name: "streaming.py",
    lines: 195,
    roleEn: "Structured Streaming with live ML scoring, p95 spikes & 1h windows",
    roleAr: "البث المباشر والتنبيهات اللحظية وتلخيص كل ساعة",
    summaryEn:
      "This script is the Watchtower stage (Spark Structured Streaming). It opens stats.json to grab both the per-region p95 limits (from batch_sql.py) and the saved ML model (from ml_model.py), watches incoming JSONL files two at a time, flags risky readings in streaming_alerts, and builds 1-hour summary scoreboards in streaming_windows using a 30-minute watermark and checkpoints.",
    summaryAr:
      "الملف ده هو برج المراقبة (Spark Structured Streaming). بيفتح stats.json وياخد منه حدود الـ p95 بتاعة كل منطقة (من batch_sql.py) والموديل المتدرّب (من ml_model.py)، وبعدين يراقب ملفات JSONL الجديدة ملفّين ملفّين. أي قراءة خطرة بيسجّلها فورًا في streaming_alerts، وفي نفس الوقت بيعمل ملخّص لكل ساعة في streaming_windows مع watermark نص ساعة وملفات checkpoints عشان ما يعيدش قراءة أي ملف مرتين.",
    sections: [
      {
        start: 1,
        titleEn: "Docstring, Imports & Stream Schema",
        titleAr: "الوصف والمكتبات وتحديد شكل بيانات البث",
        code: `"""Step 5: Simple, beginner-friendly Spark Structured Streaming script.

What it does:
1. Reads stats.json to load the p95 limits (from batch_sql.py) and saved ML model (from ml_model.py).
2. Reads incoming .jsonl grid files from data/stream/<run_id>/ two files at a time.
3. Scores every event live with the ML model and checks for spikes above batch p95.
4. Saves real-time alerts and 1-hour summary windows as Parquet (with checkpoints).
"""

import argparse
import json
import os
import shutil
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Exact shape of each line in the .jsonl stream files
STREAM_SCHEMA = T.StructType([
    T.StructField("event_time", T.StringType()),
    T.StructField("region_id", T.IntegerType()),
    T.StructField("region_name", T.StringType()),
    T.StructField("intensity_forecast", T.DoubleType()),
    T.StructField("intensity_index", T.StringType()),
    T.StructField("biomass_pct", T.DoubleType()),
    T.StructField("coal_pct", T.DoubleType()),
    T.StructField("imports_pct", T.DoubleType()),
    T.StructField("gas_pct", T.DoubleType()),
    T.StructField("nuclear_pct", T.DoubleType()),
    T.StructField("hydro_pct", T.DoubleType()),
    T.StructField("solar_pct", T.DoubleType()),
    T.StructField("wind_pct", T.DoubleType()),
    T.StructField("run_id", T.StringType()),
])`,
        en: "We import PipelineModel so we can reload the saved ML brain, plus standard Spark helpers. Spark Structured Streaming requires an explicit schema when reading JSONL files, so STREAM_SCHEMA tells Spark the exact name and type of every field on each incoming line.",
        ar: "بنستورد PipelineModel عشان نقدر نعيد تحميل الموديل المحفوظ، مع أدوات Spark العادية. وفي الـ Structured Streaming لازم نحدد شكل البيانات مسبقًا، عشان كده STREAM_SCHEMA بتقول لـ Spark اسم ونوع كل حقل جوه كل سطر بيوصل في ملفات الـ JSONL."
      },
      {
        start: 41,
        titleEn: "Paths, Clean Reset & Load stats.json",
        titleAr: "تحديد المسارات وقراءة stats.json وتشغيل Spark",
        code: `def main():
    # Read command-line options
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--data-dir", default="/opt/project/data")
    parser.add_argument("--live", action="store_true", help="Keep checking every 5 seconds for live demo")
    args = parser.parse_args()

    run_id = args.run_id
    data_dir = Path(args.data_dir)
    event_log_dir = os.getenv("SPARK_EVENT_LOG_DIR", "/opt/project/spark-events")

    # Folders used by streaming
    stats_file = data_dir / "shared" / run_id / "stats.json"
    stream_folder = data_dir / "stream" / run_id
    alerts_folder = data_dir / "curated" / "streaming_alerts" / f"run_id={run_id}"
    windows_folder = data_dir / "curated" / "streaming_windows" / f"run_id={run_id}"
    checkpoint_folder = data_dir / "checkpoints" / run_id

    # In normal mode (used by Airflow), clear old outputs so re-runs stay clean
    if not args.live:
        for folder in (checkpoint_folder, alerts_folder, windows_folder):
            if folder.exists():
                shutil.rmtree(folder)

    # ---- 1. Load stats.json (p95 limits + saved ML model info) ----
    stats = json.loads(stats_file.read_text(encoding="utf-8"))
    model_path = stats["ml"]["model_path"]
    risk_threshold = float(stats["ml"]["risk_threshold"])

    # Start Spark and save logs for the Spark History Server UI
    spark = (
        SparkSession.builder
        .appName(f"SmartEnergy-Streaming-{run_id}")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", f"file://{event_log_dir}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")`,
        en: "We define all input, output, and checkpoint folders for this run_id. In normal Airflow mode (without --live), we clear old checkpoint and output folders so re-running the same run_id never duplicates rows. Then we read model_path and risk_threshold (0.5) from stats.json and start Spark with event logging enabled.",
        ar: "بنحدد مجلدات القراءة والحفظ والـ checkpoint الخاصة بالـ run_id. وفي الوضع العادي (اللي Airflow بيستخدمه بدون --live) بنمسح المجلدات القديمة قبل ما نبدأ عشان لو عدنا التشغيل ما يحصلش تكرار. بعدين بنقرأ مسار الموديل وعتبة الخطر (0.5) من stats.json ونشغّل Spark."
      },
      {
        start: 84,
        titleEn: "Load Saved Model & Broadcast p95 Limits",
        titleAr: "تحميل الموديل وتجهيز جدول حدود الـ p95 الصغير",
        code: `    try:
        # Load the winning model trained by ml_model.py
        ml_model = PipelineModel.load(model_path)

        # Turn each region's batch p95 limit into a tiny lookup table
        limit_rows = []
        for region_name, values in stats["region_thresholds"].items():
            limit_rows.append((region_name, float(values["p95_intensity"])))
        limits_df = spark.createDataFrame(limit_rows, ["region_name", "batch_p95_intensity"])`,
        en: "We load the exact trained PipelineModel saved by ml_model.py in Step 4, and we turn the 14 regions' historical p95 limits (from batch_sql.py in Step 3) into a tiny 14-row DataFrame called limits_df. That lets Spark attach every region's normal peak limit to incoming stream events effortlessly.",
        ar: "هنا بنحمّل الموديل الفايز اللي درّبه وحفظه ml_model.py، وبنحوّل حدود الـ p95 بتاعة الـ 14 منطقة (من batch_sql.py) لجدول صغير جدًا اسمه limits_df. ده بيخلّي Spark يقدر يقارن كل قراءة جديدة بحد الـ p95 التاريخي بتاع منطقتها بسهولة جدًا."
      },
      {
        start: 94,
        titleEn: "Step 2: Read Incoming JSONL Stream & Clean",
        titleAr: "الخطوة 2: قراءة ملفات البث 2 في كل دفعة وتنظيفها",
        code: `        # ---- 2. Read incoming JSONL files as a stream (2 files per batch) ----
        raw_stream = (
            spark.readStream
            .schema(STREAM_SCHEMA)
            .option("maxFilesPerTrigger", 2)
            .json(str(stream_folder))
        )

        # Clean stream rows and attach each region's p95 limit
        clean_stream = (
            raw_stream
            .filter("region_id BETWEEN 1 AND 14 AND intensity_forecast >= 0")
            .withColumn("event_ts", F.to_timestamp(F.trim("event_time"), "yyyy-MM-dd'T'HH:mm'Z'"))
            .filter("event_ts IS NOT NULL")
            .withColumn("reading_hour", F.hour("event_ts"))
            .withColumn("is_weekend", F.when(F.dayofweek("event_ts").isin(1, 7), 1).otherwise(0))
            .join(F.broadcast(limits_df), on="region_name", how="left")
        )`,
        en: "spark.readStream watches stream_folder and processes at most 2 JSONL files per micro-batch (maxFilesPerTrigger=2) so you can clearly see separate batches in Spark UI. Every incoming batch gets cleaned the same way as batch_sql.py (keep regions 1–14, parse event_ts, compute reading_hour and is_weekend) and receives batch_p95_intensity via a fast broadcast join (copying the tiny 14-row table to every worker instead of shuffling).",
        ar: "spark.readStream بتراقب مجلد ملفات البث وبتقرا ملفّين فقط في كل دفعة (maxFilesPerTrigger=2) عشان الدفعات تبان واضحة في Spark UI. كل دفعة جديدة بتتنضّف بنفس طريقة batch_sql.py (مناطق 1 لـ 14، تحويل الوقت، استخراج الساعة ونهاية الأسبوع)، وبنلصق فيها حد الـ p95 باستخدام broadcast join (أسرع طريقة لربط جدول ضخم بجدول صغير جدًا من غير shuffle)."
      },
      {
        start: 113,
        titleEn: "Step 3: Live ML Scoring & Trigger Mode",
        titleAr: "الخطوة 3: التوقع اللحظي بالموديل واختيار وضع التشغيل",
        code: `        # ---- 3. Score every live event with the saved ML model ----
        scored_stream = (
            ml_model.transform(clean_stream)
            .withColumn("ml_risk_prob", F.round(vector_to_array("probability")[1], 4))
            .withColumn("is_ml_alert", F.col("ml_risk_prob") >= risk_threshold)
            .withColumn("is_p95_spike", F.col("intensity_forecast") > F.col("batch_p95_intensity"))
        )

        # Normal mode processes waiting files and stops; --live stays running every 5s
        if args.live:
            run_mode = {"processingTime": "5 seconds"}
        else:
            run_mode = {"availableNow": True}`,
        en: "This runs the saved ML model on every incoming stream event and creates three columns: ml_risk_prob (probability of high carbon), is_ml_alert (true when risk is >= 0.5), and is_p95_spike (true when the live reading actually beats that region's historical 95th percentile peak!). In --live mode it checks every 5 seconds forever; otherwise availableNow processes all waiting files in micro-batches and stops cleanly for Airflow.",
        ar: "هنا الموديل المحفوظ بيشتغل مباشرة على كل قراءة جديدة ويطلع 3 أعمدة: ml_risk_prob (نسبة خطر الكربون العالي)، is_ml_alert (true لو النسبة 0.5 أو أكتر)، و is_p95_spike (true لو القراءة الحالية عدّت أعلى حد تاريخي 95% للمنطقة نفسها!). لو شغّلت --live هيفضل صاحي يشيك كل 5 ثواني، غير كده availableNow بتعالج كل الملفات الموجودة وتقفل بنضافة عشان Airflow."
      },
      {
        start: 127,
        titleEn: "Step 4: Write Output A — Real-Time Risk Alerts",
        titleAr: "الخطوة 4: حفظ التنبيهات اللحظية (streaming_alerts)",
        code: `        # ---- 4. Save Output A: real-time risky alerts ----
        alerts_stream = scored_stream.filter("is_ml_alert OR is_p95_spike").select(
            "event_ts",
            "region_name",
            "intensity_forecast",
            "batch_p95_intensity",
            "ml_risk_prob",
            "is_ml_alert",
            "is_p95_spike",
            "run_id",
        )
        alerts_query = (
            alerts_stream.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", str(alerts_folder))
            .option("checkpointLocation", str(checkpoint_folder / "alerts"))
            .trigger(**run_mode)
            .start()
        )`,
        en: "This first stream sink keeps only risky events (where either the ML model flagged it OR it broke the region's historical p95 peak) and appends them as Parquet files inside streaming_alerts. Its checkpointLocation acts as a bookmark tracking exactly which JSONL files were already checked.",
        ar: "المخرج الأول ده بيفلتر الأحداث الخطرة بس (يا إما الموديل حذّر منها أو عدّت حد الـ p95 التاريخي) وبيضيفها أول بأول في ملفات Parquet جوه streaming_alerts. ومجلد checkpointLocation شغال زي علامة مرجعية بتفتكر إيه الملفات اللي اتراجعت خلاص."
      },
      {
        start: 148,
        titleEn: "Step 5: Write Output B — 1-Hour Windows with Watermark",
        titleAr: "الخطوة 5: ملخص كل ساعة مع watermark نص ساعة",
        code: `        # ---- 5. Save Output B: 1-hour summary windows (30-min watermark) ----
        windows_stream = (
            scored_stream
            .withWatermark("event_ts", "30 minutes")
            .groupBy(F.window("event_ts", "1 hour"), "run_id")
            .agg(
                F.count("*").alias("events"),
                F.round(F.avg("intensity_forecast"), 1).alias("avg_intensity"),
                F.round(F.avg("ml_risk_prob"), 3).alias("avg_ml_risk"),
                F.sum(F.when(F.col("is_ml_alert") | F.col("is_p95_spike"), 1).otherwise(0)).alias("alert_count"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "events",
                "avg_intensity",
                "avg_ml_risk",
                "alert_count",
                "run_id",
            )
        )
        windows_query = (
            windows_stream.writeStream
            .outputMode("append")
            .format("parquet")
            .option("path", str(windows_folder))
            .option("checkpointLocation", str(checkpoint_folder / "windows"))
            .trigger(**run_mode)
            .start()
        )`,
        en: "The second stream sink builds a 1-hour scoreboard showing how many events arrived, the average intensity, average ML risk, and total alerts per hour. withWatermark('event_ts', '30 minutes') tells Spark to wait up to 30 minutes for any late-arriving data before finalizing and writing a completed hour window. It uses its own separate checkpoint folder (windows) so both streams track progress independently.",
        ar: "المخرج الثاني بيعمل ملخّص لكل ساعة: كام قراءة وصلت، متوسط الكربون، متوسط خطر الموديل، وعدد التنبيهات في الساعة دي. withWatermark('event_ts', '30 minutes') بتقول لـ Spark يستنى لحد 30 دقيقة لأي بيانات متأخرة قبل ما يقفل نتيجة الساعة ويكتبها. وليه مجلد checkpoint خاص بيه (windows) منفصل عن التنبيهات."
      },
      {
        start: 179,
        titleEn: "Wait for Completion & Print Quick Preview",
        titleAr: "الانتظار حتى النهاية وطباعة معاينة سريعة",
        code: `        # Wait until both streams finish processing
        alerts_query.awaitTermination()
        windows_query.awaitTermination()

        # Show quick preview tables in the terminal
        print(f"\\n[Streaming] Alerts saved -> {alerts_folder}")
        spark.read.parquet(str(alerts_folder)).orderBy(F.desc("ml_risk_prob")).show(10, truncate=False)

        print(f"[Streaming] 1-hour windows saved -> {windows_folder}")
        spark.read.parquet(str(windows_folder)).orderBy("window_start").show(20, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()`,
        en: "awaitTermination() keeps Python waiting until both streaming queries finish processing all waiting files (or until you press Ctrl+C in --live mode). Then it reads the saved Parquet outputs back and prints a neat preview of the top alerts and 1-hour windows right in the terminal.",
        ar: "awaitTermination() بتخلّي البرنامج مستني لحد ما المسارين (التنبيهات والنوافذ) يخلصوا معالجة كل الملفات الموجودة (أو لحد ما توقفه بـ Ctrl+C في وضع --live). وبعدين بتقرا النتايج من Parquet وتطبع معاينة واضحة ليهم في الشاشة."
      }
    ]
  },

  {
    id: "pipeline_dag",
    name: "dags/pipeline_dag.py",
    lines: 48,
    roleEn: "Airflow DAG scheduling & chaining all 5 tasks with one run_id",
    roleAr: "ملف Airflow اللي بيربط ويشغّل الـ 5 مهام بالترتيب",
    summaryEn:
      "This short file is the Boss (Apache Airflow). It does not process data itself — instead, it tells Airflow when to run the pipeline (daily), creates one safe shared run_id, runs fetch_historical and fetch_stream in parallel, chains batch_sql → ml_model → streaming in exact order, retries once if anything glitches, and tracks everything in the Airflow UI at localhost:8080.",
    summaryAr:
      "الملف الصغير ده هو المدير (Apache Airflow). مش بيعالج بيانات بنفسه، لكن بينظّم الشغل كله: بيحدد إن البايبلاين يشتغل يوميًا، بيطلع run_id واحد آمن لكل المهام، بيشغّل تحميل البيانات التاريخية وبيانات البث في نفس الوقت، وبعدين يرتّب batch_sql ثم ml_model ثم streaming بالترتيب الصح، وبيعرض كل حاجة على واجهة Airflow عند localhost:8080.",
    sections: [
      {
        start: 1,
        titleEn: "Imports & Shared Variables",
        titleAr: "الاستيراد وتجهيز run_id المشترك",
        code: `"""Step 6: Simple Airflow DAG connecting all 4 Smart Energy stages with one run_id."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

# One shared run_id safe for file paths
RUN_ID = "{{ run_id | replace(':', '_') | replace('+', '_') }}"
DATA_DIR = "/opt/project/data"`,
        en: "We import DAG (to define the workflow) and BashOperator (to run Python commands just like in a terminal). RUN_ID is an Airflow Jinja template that takes Airflow's unique run ID and replaces ':' and '+' with '_' so folder names work cleanly on both Windows and Linux. DATA_DIR points to our shared project data folder inside Docker.",
        ar: "بنستورد DAG عشان نعرّف خط سير الشغل، و BashOperator عشان ننفّذ أوامر بايثون عادية كأننا في التيرمنال. المتغيّر RUN_ID بيستخدم Jinja template في Airflow وياخد رقم التشغيلة ويبدّل الرموز : و + بشرطة سفلية _ عشان أسماء المجلدات تشتغل من غير مشاكل على ويندوز ولينكس. و DATA_DIR هو مكان مجلد البيانات جوه Docker."
      },
      {
        start: 12,
        titleEn: "DAG Schedule & Safeguards",
        titleAr: "إعدادات الجدول الزمني وحماية التشغيل",
        code: `with DAG(
    dag_id="smart_energy_pipeline",
    start_date=datetime(2026, 12, 19),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15)},
    description="Real UK Grid data -> Spark SQL -> Spark ML -> Structured Streaming",
) as dag:`,
        en: "This configures how Airflow manages our workflow. dag_id gives it the name shown in the UI. start_date=2026-12-19 with schedule='@daily' and catchup=False means unpausing it today does NOT fire an old yesterday run — the next automatic run happens tomorrow. max_active_runs=1 stops two runs from overlapping. retries=1 with a 15-second delay automatically tries once more if the API has a brief hiccup.",
        ar: "الجزء ده بيظبط إعدادات الجدولة. dag_id هو الاسم اللي بيظهر في الواجهة. start_date بتاريخ النهاردة مع schedule='@daily' و catchup=False بيمنع Airflow من إنه يشغّل تشغيلات قديمة فجأة أول ما نفعّل الـ DAG. و max_active_runs=1 بتضمن إن مفيش تشغيلتين يشتغلوا فوق بعض، و retries=1 بتعيد المحاولة مرة لو حصل عطل بسيط مؤقت في الإنترنت."
      },
      {
        start: 21,
        titleEn: "Define the 5 Tasks",
        titleAr: "تعريف الـ 5 مهام",
        code: `    fetch_historical = BashOperator(
        task_id="fetch_historical",
        bash_command=f"python /opt/project/data_fetch.py --mode historical --run-id {RUN_ID} --data-dir {DATA_DIR} --days 30",
    )

    fetch_stream = BashOperator(
        task_id="fetch_stream",
        bash_command=f"python /opt/project/data_fetch.py --mode stream --run-id {RUN_ID} --data-dir {DATA_DIR} --hours 24",
    )

    batch_sql = BashOperator(
        task_id="batch_sql",
        bash_command=f"python /opt/project/batch_sql.py --run-id {RUN_ID} --data-dir {DATA_DIR}",
    )

    ml_model = BashOperator(
        task_id="ml_model",
        bash_command=f"python /opt/project/ml_model.py --run-id {RUN_ID} --data-dir {DATA_DIR}",
    )

    streaming = BashOperator(
        task_id="streaming",
        bash_command=f"python /opt/project/streaming.py --run-id {RUN_ID} --data-dir {DATA_DIR}",
    )`,
        en: "Each BashOperator defines one box you see in the Airflow UI Graph. Notice how all 5 commands receive the exact same --run-id and --data-dir! fetch_historical pulls 30 days of CSV data, fetch_stream pulls 24 hours of JSONL files, batch_sql runs Spark SQL, ml_model trains and saves the Spark ML model, and streaming runs live scoring and window aggregation.",
        ar: "كل BashOperator بيعمل مربع واحد من اللي بنشوفهم في رسمة Airflow. لاحظ إن الـ 5 أوامر كلهم بياخدوا نفس الـ run_id ونفس مجلد البيانات! الأول بينزّل 30 يوم CSV، الثاني بينزّل 24 ساعة JSONL، الثالث بيشغّل Spark SQL، الرابع بيدرّب موديل Spark ML، والخامس بيشغّل البث المباشر والتنبيهات."
      },
      {
        start: 46,
        titleEn: "Connect Task Dependencies",
        titleAr: "توصيل ترتيب المهام ببعضها",
        code: `    # Connected pipeline order
    fetch_historical >> batch_sql >> ml_model >> streaming
    fetch_stream >> streaming`,
        en: "These last two lines draw the arrows of the pipeline. The >> operator means 'must finish before the next task starts'. fetch_historical and fetch_stream have no arrow between them, so Airflow runs both in parallel to save time. streaming waits until BOTH ml_model (which finishes after batch_sql) AND fetch_stream have succeeded.",
        ar: "آخر سطرين هما اللي بيرسموا الأسهم بين المهام. علامة >> معناها (خلص الأول وبعدين شغّل اللي بعده). بما إن مفيش سهم بين fetch_historical و fetch_stream فالاتنين بيشتغلوا في نفس الوقت توفيرًا للوقت. ومهمة streaming بتستنى لحد ما الاتنين يخلصوا: ml_model (اللي بعد batch_sql) و fetch_stream."
      }
    ]
  }
];
