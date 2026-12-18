> **Note:** This repository is an archived academic submission snapshot. For the actively maintained version, see [tahadeab-ai/student_data_pipeline](https://github.com/tahadeab-ai/student_data_pipeline).

## Quickstart (Synthetic Data & Pipeline)

```bash
python scripts/generate_synthetic_data.py && python main.py
```

# خط أنابيب تكامل وهندسة بيانات الطلاب (Student Data Integration & ETL Pipeline)

[![MIT license for repository code](https://img.shields.io/badge/Code%20license-MIT-334155?style=flat-square)](LICENSE)
[![Offline ETL validation on pull requests](https://github.com/tahadeab-ai/pipline_final_project/actions/workflows/pr-validation.yml/badge.svg?event=pull_request)](https://github.com/tahadeab-ai/pipline_final_project/actions/workflows/pr-validation.yml)

[![Python](https://img.shields.io/badge/Python-306998?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![pandas](https://img.shields.io/badge/pandas-150458?style=flat-square&logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![MongoDB connector](https://img.shields.io/badge/MongoDB-00684A?style=flat-square&logo=mongodb&logoColor=white)](https://www.mongodb.com/docs/)

مشروع متكامل لهندسة وتكامل البيانات من مصادر متعددة وتجهيزها لأنظمة التحليل والذكاء الاصطناعي، مبني وفق أفضل الممارسات الهندسية ومبادئ البنية البرمجية النظيفة (Modular Architecture).

---

## الطالب : طه محمد محمد ذياب

## 1. نظرة عامة على المشروع (Project Overview)

في بيئات العمل الإنتاجية، تكون البيانات التعليمية والأكاديمية موزعة بين عدة أنظمة مستقلة (ملفات مسطحة، واجهات برمجة تطبيقات سحابية، وقواعد بيانات علائقية، وقواعد بيانات وثائقية، وصفحات الويب). يهدف هذا المشروع إلى بناء خط أنابيب بيانات (ETL Pipeline) مؤتمت وقوي يقوم بسحب بيانات الطلاب من 5 مصادر مختلفة (CSV، REST API، SQLite Database، MongoDB، و Web Scraper)، وتوحيدها، وتنقيتها، ومعالجة القيم المفقودة والتكرارات، وتطبيق قواعد جودة صارمة لعزل البيانات غير الصالحة، وإنتاج مجموعة بيانات نهائية عالية الجودة جاهزة للتحليل الإحصائي ونماذج تعلم الآلة (Machine Learning Ready)، مع حفظ المخرجات في ملفات CSV وقاعدة بيانات MongoDB.

---

## 2. بنية المشروع البرمجية (Architecture)

تم تصميم المشروع وفق مبدأ فصل الاهتمامات (Separation of Concerns) وبنية الحزم البرمجية المستقلة:

```
student_data_pipeline/
│
├── app/
│   ├── __init__.py
│   ├── sources/                  # طبقة استخراج البيانات (Extraction Layer)
│   │   ├── __init__.py
│   │   ├── base_source.py        # فئة أساسية مجردة قابلة لإعادة الاستخدام (BaseSource)
│   │   ├── csv_source.py         # استخراج ملفات CSV
│   │   ├── api_source.py         # استخراج REST API مع معالجة الأخطاء والـ Fallback
│   │   ├── database_source.py    # استخراج SQLite باستخدام استعلامات Relational Joins
│   │   ├── mongodb_source.py        # MongoDB document extraction
│   │   └── web_scraper_source.py    # HTML scraping with CSS selectors
│   │
│   ├── transformation/           # طبقة المعالجة والتنظيف والدمج
│   │   ├── __init__.py
│   │   ├── cleaner.py            # إزالة التكرارات، توحيد النصوص، ومعالجة القيم المفقودة
│   │   ├── transformer.py        # توحيد أسماء الأعمدة، تحويل الأنواع، وإنشاء الميزات المشتقة
│   │   └── integration.py        # دمج المصادر مع تتبع سلالة البيانات (Data Lineage)
│   │
│   ├── validation/               # طبقة التحقق وجودة البيانات
│   │   ├── __init__.py
│   │   └── quality.py            # فحص القواعد السبع وفرز السجلات المرفوضة بأسبابها
│   │
│   ├── output/                   # طبقة التصدير والتخزين (Load Layer)
│   │   ├── __init__.py
│   │   ├── csv_writer.py         # حفظ مجموعات البيانات المعالجة والمرفوضة
│   │   └── mongodb_writer.py     # حفظ البيانات المعالجة في قاعدة بيانات MongoDB
│   │
│   └── utils/                    # الأدوات المساعدة والإعدادات
│       ├── __init__.py
│       ├── config.py             # قارئ ملف الإعدادات YAML/JSON
│       └── logger.py             # نظام التسجيل (Logging) الموحد
│
├── data/
│   ├── raw/                      # البيانات الخام غير المعدلة
│   │   ├── students.csv          # المصدر الأول: CSV
│   │   ├── students_api.json     # بيانات الـ API الاحتياطية
│   │   ├── students_mongodb.json # بيانات MongoDB الاحتياطية
│   │   └── students_web.html     # بيانات كاشط الويب الاحتياطية
│   ├── processed/                # البيانات النظيفة المعالجة
│   │   └── final_dataset.csv     # الناتج النهائي المعتمد
│   └── rejected/                 # البيانات المرفوضة مع أسباب الرفض
│       └── rejected_records.csv
│
├── database/
│   └── students.db               # المصدر الثالث: قاعدة بيانات SQLite العلائقية
│
├── tests/                        # حزمة الاختبارات الشاملة (24 اختباراً تغطي كافة الوحدات والتكامل)
│   ├── __init__.py
│   ├── test_csv_source.py        # Test 1: اختبار قراءة CSV
│   ├── test_api_source.py        # Test 2: اختبار اتصال واستخراج API
│   ├── test_database_source.py   # Test 3: اختبار استخراج SQLite
│   ├── test_mongodb_source.py    # اختبار استخراج MongoDB والـ Fallback والـ Fingerprint
│   ├── test_web_scraper_source.py# اختبار كشط الويب Web Scraper ومطابقة الأعمدة
│   ├── test_cleaner.py           # Tests 4 & 5: اختبار إزالة التكرارات وتعويض المفقود
│   ├── test_validation.py        # Test 6: اختبار عزل ورفض البيانات الخاطئة
│   ├── test_integration.py      # Test 7: اختبار تكامل المصادر المتعددة
│   ├── test_mongodb_writer.py    # اختبار حفظ المخرجات النهائية في MongoDB
│   └── test_pipeline_e2e.py      # Test 8: اختبار تشغيل الـ Pipeline بالكامل
│
├── logs/
│   └── pipeline.log              # سجلات تنفيذ الـ Pipeline
│
├── mock_api.py                   # خادم API محلي خفيف للاختبارات الحية والتشغيل المستقل
├── config.yaml                   # ملف إعدادات مسارات وبيانات الـ Pipeline
├── main.py                       # نقطة البداية وتشغيل الـ Pipeline مع مقاييس الأداء
├── requirements.txt              # الحزم المطلوبة
└── README.md                     # التوثيق الشامل والإجابة عن الأسئلة
```

---

## 3. مصادر البيانات (Data Sources)

تم الاعتماد على 5 مصادر غير متجانسة:

1. **المصدر الأول – ملف CSV (`data/raw/students.csv`)**:
   - يحتوي على البيانات الديموغرافية الأساسية: `student_id`, `student_name`, `age`, `major`, `city`.
   - يحتوي على مشاكل جودة واقعية مقصودة لاختبار متانة الـ Pipeline (مسافات زائدة `" sanaa "`, حروف بأحجام مختلفة `"SANAA"`, أعمار غير منطقية `-4`, سجلات مكررة, وسجلات بدون معرف).

2. **المصدر الثاني – REST API (`mock_api.py` / `data/raw/students_api.json`)**:
   - يمثل واجهة خدمة أكاديمية توفر: `student_id`, `gpa`, `attendance`, `status`.
   - تدعم الفئة `APISource` الاتصال الشبكي الحي عبر مكتبة `requests`، وتتعامل باحترافية مع:
     - أخطاء انقطاع الاتصال (`ConnectionError`).
     - انتهاء مهلة الطلب (`Timeout`).
     - أكواد أخطاء HTTP (مثل `404`, `500`).
     - الاستجابات الفارغة وغير المتوافقة مع JSON (`Invalid JSON`).
     - التبديل التلقائي الذكي للبيانات المحلية البديلة عند تعذر الوصول للسيرفر (`Mock Fallback`).

3. **المصدر الثالث – قاعدة بيانات SQLite (`database/students.db`)**:
   - قاعدة بيانات علائقية تضم جدولي `courses` و `enrollments`.
   - تقوم الفئة `DatabaseSource` بتنفيذ استعلام `JOIN` تجميعي لحساب متوسط درجات الطالب في المقررات لضمان الحفاظ على مفتاح الربط الفردي `student_id`.

4. **المصدر الرابع – MongoDB (قاعدة البيانات 'university'، والمجموعة 'students')**:
   - يخزن وثائق بيانات الطلاب وتتضمن: `student_id`, `gpa`, `attendance`, `status`.
   - يستخدم مكتبة `pymongo`، ويدعم بيانات الاعتماد عبر متغيرات البيئة (`uri_env`, `database_env`)، وفلترة الاستعلامات عبر `query_filter`، والتبديل التلقائي لملف JSON احتياطي محلي (`mock_fallback_path`) عند تعذر الاتصال بالسيرفر.
   - تُرجع الدالة `extract()` قائمة بالوثائق (Documents) التي يقوم `main.py` بتطبيعها وتحويلها إلى إطار بيانات `DataFrame`.

5. **المصدر الخامس – كاشط الويب Web Scraper (صفحة HTML)**:
   - يستخدم `requests` + `BeautifulSoup4` لكشط جدول بيانات الطلاب من صفحات الويب.
   - يتم ضبطه عبر `row_selector` (محدد CSS لكل صف) ومخطط مطابقة الأعمدة `column_mapping` (محدد CSS لكل عمود، ونمط الاستخراج `extract`، وقيمة افتراضية `default`).
   - يدعم الرجوع تلقائياً لملف HTML محلي (`fallback_html_path`) في حال عدم إمكانية الوصول إلى الرابط الهدف (`auto_fallback = true`).
   - تُرجع الدالة `extract()` إطار بيانات `DataFrame`.

---

## 4. مراحل خط الأنابيب (ETL Pipeline Stages)

يمر تدفق البيانات بالمراحل الست التالية:

```
[CSV Source]      ──┐
[REST API]        ──┤
[SQLite DB]       ──┼──> [1. Extract] ──> [2. Pre-Clean & Deduplicate] ──> [3. Integrate on student_id]
[MongoDB]         ──┤                                                                │
[Web Scraper]     ──┘                                                                ▼
[Load: final_dataset.csv & MongoDB] <── [Valid] ── <── [5. Validate Rules] <── [4. Transform & Feature Eng.]
                                           │
[Load: rejected_records.csv]        <── [Invalid]
```

1. **Extract (الاستخراج)**: استدعاء الفئات المشتقة من `BaseSource` لكل مصدر بشكل مستقل وموثق بالسجلات (بما في ذلك MongoDB و Web Scraper).
2. **Pre-Clean & Deduplicate (التنقية الأولية)**: إزالة الفراغات المتروكة في النصوص، توحيد حالة الأحرف، وإزالة التكرارات على مستوى المصدر الأولي مع الاحتفاظ بأول سجل صحيح.
3. **Integrate (الدمج وتكامل البيانات)**: دمج البيانات من المصادر عبر ربط علائقي (`Outer Merge`) باستخدام مفتاح `student_id`، مع توليد حقل `data_lineage` لتسجيل مصادر كل صف.
4. **Transform & Feature Engineering (التحويل وهندسة الميزات)**:
   - تحويل الأنواع النصية إلى أرقام عشرية وصحيحة مع تدقيق الأخطاء (`errors='coerce'`).
   - تعويض القيم المفقودة بالوسيط الحسابي (`Median`) لـ `gpa` و `attendance` وبالوسط الحسابي (`Mean`) لـ `score`.
   - اشتقاق عمود `performance_level`:
     - `GPA >= 3.5`: Excellent
     - `GPA >= 3.0`: Very Good
     - `GPA >= 2.5`: Good
     - `GPA >= 2.0`: Acceptable
     - `GPA < 2.0`: At Risk
   - اشتقاق عمود `attendance_status`:
     - `attendance >= 75%`: Good
     - `attendance < 75%`: Low
   - اشتقاق عمود `academic_standing`:
     - `score >= 60`: Passed
     - `score < 60`: Failed
5. **Quality Validation (التحقق والفرز)**: تطبيق القواعد المؤسسية الصارمة وتقسيم البيانات إلى بيانات مقبولة وأخرى مرفوضة.
6. **Load (التخزين والتحميل)**: حفظ البيانات النهائية الصالحة في `data/processed/final_dataset.csv` وتصديرها مباشرة إلى مجموعة MongoDB (`final_students`)، وحفظ البيانات غير الصالحة في `data/rejected/rejected_records.csv`.

---

## 5. قواعد جودة البيانات وفرز المرفوضات (Data Quality Rules)

يطبق نظام الجودة القواعد السبع المنصوص عليها:
- **Rule 1**: معرف الطالب `student_id` لا يمكن أن يكون فارغًا (`NOT NULL`).
- **Rule 2**: معرف الطالب `student_id` يجب أن يكون فريدًا داخل مجموعة البيانات (`UNIQUE`).
- **Rule 3**: العمر يجب أن يقع ضمن النطاق المقبول: $16 \le \text{age} \le 80$.
- **Rule 4**: المعدل التراكمي يجب أن يقع ضمن النطاق الأكاديمي: $0.0 \le \text{GPA} \le 4.0$.
- **Rule 5**: نسبة الحضور يجب أن تتراوح بين $0\%$ و $100\%$.
- **Rule 6**: درجة المقرر يجب أن تتراوح بين $0$ و $100$.
- **Rule 7**: توافق المعرفات وصحة تكاملها عبر المصادر المختلفة.

أي سجل يخالف قاعدة أو أكثر يتم عزله فوراً وإرساله إلى ملف `data/rejected/rejected_records.csv` مع تسجيل سبب الرفض المفصل في عمود `error_reason` (مثل: `Invalid Age: -4 (Rule 3)` أو `Invalid GPA: 4.85 (Rule 4); Invalid Score: 150.0 (Rule 6)`).

---

## 6. متطلبات التميز المنفذة (Excellence Features)

1. **Pipeline Configuration (`config.yaml`)**:
   - إدارة مركزية لجميع المسارات، إعدادات مهلة الشبكة، حدود التحقق من البيانات، واستراتيجيات التعويض، بالإضافة إلى إعدادات مصادر MongoDB و Web Scraper والمخرجات.
2. **Incremental Processing (المعالجة التزايدية)**:
   - فحص بصمة الملفات (`MD5 Hash`) لقاعدة البيانات وملف CSV وبصمات MongoDB و Web Scraper وسجل الحالة في `logs/pipeline_state.json`؛ لتفادي إعادة الحساب المرهقة إن لم يطرأ تغيير على المصادر.
3. **Data Lineage (سلالة البيانات)**:
   - إضافة عمود `data_lineage` لكل سجل نهائي لمعرفة المصادر التي ساهمت في تكوينه (مثل `CSV + API + DATABASE + MONGODB + WEB_SCRAPER`).
4. **Pipeline Metrics (مقاييس الأداء)**:
   - طباعة جدول ملخص تنفيذي بعد كل عملية معالجة يوضح أعداد السجلات المستخرجة والمدمجة والمحفوظة في MongoDB وزمن التنفيذ بالثواني.
5. **Reusable Extensible Architecture (بنية قابلة لإعادة الاستخدام)**:
   - توفير فئة أساسية `BaseSource` تسمح بإضافة أي مصدر مستقبلي (مثل PostgreSQL، MongoDB، أو Parquet) بدون لمس منطق الـ Pipeline الرئيسي، حيث تمت إضافة مصدري MongoDB و Web Scraper بنجاح كامتدادات مباشرة ودون المساس بالمنطق الأساسي للتدفق.
6. **Multi-Target Loading (تعدد وجهات التخزين)**:
   - دعم التخزين المزدوج للبيانات النظيفة في ملفات مسطحة (`CSV`) وفي قاعدة بيانات غير علائقية (`MongoDB`) باستخدام `MongoDBWriter` لتمكين الاستعلامات السريعة.

---

## 7. التثبيت والتشغيل (Installation & Running)

### 7.1 تثبيت المتطلبات
تأكد من وجود بيئة Python 3.10+ ثم قم بتثبيت الحزم:
```bash
pip install -r requirements.txt
```

### 7.2 تشغيل خط الأنابيب (Pipeline Execution)
التشغيل التلقائي العادي (مع تفعيل الفحص التزايدي والتصدير إلى MongoDB):
```bash
python main.py
```

التشغيل القسري لإعادة معالجة البيانات حتى لو لم تتغير المصادر:
```bash
python main.py --force
```

### 7.3 تشغيل خادم الـ API التجريبي (اختياري)
يقوم الـ Pipeline بتشغيل خادم الـ API تلقائياً في الخلفية عند الحاجة، كما يمكن تشغيله يدوياً في نافذة مستقلة عبر:
```bash
python mock_api.py
```

### 7.4 تشغيل حزمة الاختبارات المؤتمتة (Automated Tests)
تم بناء 24 اختبار وحدة وتكامل لتغطية كافة مصادر البيانات (CSV, API, SQLite, MongoDB, Web Scraper)، منطق المعالجة والتنظيف والتحقق، وعمليات التخزين في MongoDB:
```bash
python -m unittest discover tests -v
```

### Offline pipeline sanity check

After installing the requirements, run the end-to-end check from the repository root.

```bash
python -m unittest tests.test_pipeline_e2e -v
```

The check generates temporary CSV, JSON, and SQLite inputs and forces the API fallback with a mocked connection error. It verifies accepted and rejected CSV rows, derived fields, source lineage, and creation of the log and state files. It runs on CPU and covers a forced run. Live HTTP, MongoDB, web scraping, incremental cache behavior, and repository datasets are outside its scope.

---

## 8. المخرجات الناتجة (Output Files & Database)

1. **`data/processed/final_dataset.csv`**:
   - يحتوي على كافة السجلات المقبولة والنظيفة، مع الأعمدة المشتقة وسلالة البيانات، جاهزة للتحليل الأكاديمي والذكاء الاصطناعي.
2. **قاعدة بيانات MongoDB (`university.final_students`)**:
   - يتم تصدير وحفظ كافة السجلات المعتمدة والصالحة مباشرة في مجموعة `final_students` داخل MongoDB لدعم الأنظمة التطبيقية وخدمات الويب الحية.
3. **`data/rejected/rejected_records.csv`**:
   - يحتوي على السجلات المستبعدة مع عمود `error_reason` يوضح سبب الرفض الدقيق لكل سجل.
4. **`logs/pipeline.log`**:
   - ملف تسجيل متسلسل زمنيًا يوضح أوقات بدء كل مرحلة، عدد السجلات المستخرجة، ومقاييس الأداء.
5. **البيانات الخام المستخرجة (`data/raw/`)**:
   - يتم الاحتفاظ بالحمولات والبيانات الخام المستخرجة داخل مجلد `data/raw/` (مثل `students_mongodb_raw.json` و `students_web_raw.html` و `url_data.json`) لأغراض التدقيق البرمجي وتتبع الأخطاء (Auditing & Debugging).

---

## 9. الإجابة عن الأسئلة النهائية للتكليف (Student Final Evaluation Q&A)

فيما يلي الإجابات الهندسية التفصيلية عن الأسئلة الواردة في وثيقة التكليف:

---

### س 1: لماذا نحتاج إلى Data Pipeline عند التعامل مع مصادر متعددة؟
**الجواب**:
1. **تعدد الصيغ والبروتوكولات (Heterogeneity)**: تختلف مصادر البيانات في طبيعتها؛ فبعضها ملفات مسطحة (CSV)، وبعضها استجابات شبكية غير متزامنة (JSON عبر REST API)، وبعضها جداول علائقية (SQL)، وبعضها وثائق NoSQL (MongoDB)، وصفحات ويب (HTML). الـ Data Pipeline يوحد طريقة استهلاك هذه المصادر عبر واجهة موحدة.
2. **ضمان جودة وتماسك البيانات (Data Consistency & Quality)**: المصادر المستقلة غالباً ما تحتوي على تضارب في الأنواع، ومسافات زائدة، واختلاف في تسمية الأعمدة، وتكرار في المعرفات. خط الأنابيب يضمن ألا تصل أي بيانات إلى وجهتها النهائية إلا بعد مطابقتها لقواعد العمل والمواصفات المعيارية.
3. **الأتمتة وقابلية التوسع (Automation & Scalability)**: يغني خط الأنابيب عن العمليات اليدوية المعرضة للخطأ البشري، مما يسمح بجدولة المعالجة بشكل متكرر والتعامل مع تدفقات بيانات متزايدة بكفاءة وموثوقية.

---

### س 2: ما الفرق بين Raw Data و Processed Data؟
**الجواب**:
- **البيانات الخام (Raw Data)**: هي البيانات كما تم جمعها من مصدرها الأصلي دون أي تعديل أو تنقية. قد تحتوي على قيم مفقودة (Missing Values)، سجلات مكررة (Duplicates)، أخطاء مطبعية ومسافات زائدة، أنواع بيانات غير ملائمة (نصوص بدلاً من أرقام)، أو قيم غير منطقية كأعمار سالبة أو درجات تتجاوز الحد الأقصى.
- **البيانات المعالجة (Processed Data)**: هي بيانات خضعت لعمليات التنقية والتحويل والتحقق؛ حيث تم توحيد بنيتها، وتصحيح أنواع حقولها، وتعويض المفقود منها أو عزله، واستبعاد القيم الشاذة والمخالفة، وإضافة ميزات مشتقة (Derived Features). وتكون هذه البيانات مهيأة وموثوقة للاستخدام المباشر في نماذج الذكاء الاصطناعي ولوحات المؤشرات (BI Dashboards).

---

### س 3: ما الفرق بين Extract و Transform و Load؟
**الجواب**:
- **Extract (الاستخراج)**: مرحلة الاتصال بمصادر البيانات المتعددة وقراءة البيانات الخام بأمان دون التأثير على أداء الأنظمة المصدرية، مع معالجة انقطاعات الاتصال وقيود الشبكة.
- **Transform (التحويل والتنقية)**: مرحلة تطبيق القواعد المنطقية والحسابية وهندسة البيانات؛ وتشمل تنظيف النصوص، تحويل الأنواع، دمج الجداول، تعويض القيم المفقودة، اشتقاق أعمدة جديدة، والتحقق من جودة البيانات.
- **Load (التحميل والتخزين)**: مرحلة كتابة وحفظ البيانات المعالجة والنهائية في المستودع الهدف (مثل Data Warehouse أو ملف CSV أو قاعدة بيانات MongoDB) لتمكين المستخدمين النهائيين وتطبيقات التحليل من الوصول إليها بسرعة وكفاءة.

---

### س 4: ما المشاكل التي واجهتها أثناء دمج البيانات؟
**الجواب**:
1. **تفاوت أنواع مفتاح الربط (`student_id`)**: في بعض المصادر كان المعرف يُقرأ كنص (`"1001"`) وفي أخرى كعدد صحيح (`1001`)، وقد يحتوي على مسافات، مما تطلب معالجة نوعية موحدة وتحويل آمن للأرقام قبل محاولة الربط.
2. **تعدد السجلات لكل طالب في المصدر العلائقي (1-to-Many Relationship)**: يحتوي جدول التسجيلات `enrollments` على عدة مقررات لنفس الطالب؛ ودمجه مباشرة يؤدي لتكرار بيانات الطالب الديموغرافية، لذا تم تطبيق استعلام تجميعي (`GROUP BY e.student_id` مع `AVG(score)`) للحفاظ على علاقة 1:1.
3. **غياب بعض السجلات في مصادر معينة**: وجود طلاب في ملف الـ CSV ليس لديهم درجات في الـ Database أو العكس، مما تطلب استخدام الربط الخارجي (`Outer Join`) وتطبيق آلية تتبع سلالة البيانات (`Data Lineage`) لمعرفة اكتمال مساهمة كل مصدر.

---

### س 5: كيف تعاملت مع Missing Values؟
**الجواب**:
تم تبني استراتيجيات تعويض (Imputation) قائمة على طبيعة الحقل وتوزيعه الإحصائي وموثقة في إعدادات المشروع:
- **المعدل التراكمي (`gpa`) ونسبة الحضور (`attendance`)**: تم استخدام الوسيط الحسابي (`Median`)، لأن الوسيط مقاوم للقيم الشاذة والمتطرفة (Outliers) بخلاف المتوسط الحسابي، مما يحافظ على التوزيع الإحصائي الطبيعي للبيانات الأكاديمية.
- **درجة المقرر (`score`)**: تم استخدام المتوسط الحسابي (`Mean`) لتعويض الدرجات وفق المعايير الأكاديمية القياسية للتوزيع الطبيعي للدرجات.
- **الحقول النصية (مثل التخصص أو المدينة)**: تم التعويض بقيمة معيارية دلالية مثل `'Unknown'`.

---

### س 6: كيف تعاملت مع Duplicate Records؟
**الجواب**:
تم التعامل مع التكرار على مرحلتين:
1. **داخل المصدر نفسه (Source Deduplication)**: عبر فحص حقل المعرف الفريد `student_id` باستخدام `drop_duplicates(subset=['student_id'], keep='first')`، حيث يتم الاحتفاظ بالظهور الأول للسجل الصحيح واستبعاد التكرارات الناتجة عن أخطاء الإدخال المزدوج، مع تسجيل عدد التكرارات المستبعدة في تقرير الأداء.
2. **أثناء التحقق من الجودة (Rule 2)**: تم تضمين فحص التكرار كقاعدة صريحة لعزل أي سجل مكرر متبقٍ وتوجيهه إلى ملف السجلات المرفوضة مع توثيق سبب الرفض.

---

### س 7: كيف تعاملت مع Invalid Records؟
**الجواب**:
وفق المبدأ الهندسي القائل بأن "البيانات الخاطئة لا تُهمل ولا تُمرر"، تم تطبيق الآلية التالية:
1. بناء فئة تحقق مخصصة `DataQualityValidator` تفحص كل صف مقابل قواعد العمل السبع (مثل: عمر سالب، معدل أكبر من 4.0، حضور يتجاوز 100%).
2. فرز البيانات إلى تيارين منفصلين:
   - **تيار البيانات الصالحة (Valid Records)**: يكمل مساره إلى ملف `final_dataset.csv` وقاعدة بيانات MongoDB.
   - **تيار البيانات المرفوضة (Rejected Records)**: يتم حفظه في `data/rejected/rejected_records.csv` مع إضافة حقل `error_reason` يحدد نصياً ورقمياً القاعدة التي تم انتهاكها والقيمة المخالفة.
3. يتيح ذلك لفرق إدارة الجودة والأنظمة المصدرية مراجعة الأخطاء وإصلاحها من المنبع دون تعطيل عمل الـ Pipeline.

---

### س 8: لماذا يجب فصل طبقة Extraction عن Transformation؟
**الجواب**:
1. **تطبيق مبدأ المسؤولية الواحدة (Single Responsibility Principle)**: فمهمة طبقة الاستخراج هي التعامل مع الاتصال الشبكي، والتوثيق، وصيغ التخزين الأولية، بينما مهمة التحويل هي تطبيق قواعد العمل وتنظيف البيانات.
2. **سهولة الصيانة والتطوير (Maintainability)**: إذا تغير عنوان الـ API أو تغيرت قاعدة البيانات من SQLite إلى PostgreSQL أو MongoDB، يتم تعديل فئة الاستخراج فقط دون المساس بقواعد التنظيف والتحويل.
3. **إمكانية إعادة الاستخدام واختبار الوحدات (Testability)**: يتيح هذا الفصل اختبار منطق التحويل والتنظيف بمعزل تام عن الشبكة وقواعد البيانات الحقيقية عبر حقن بيانات وهمية (Mock Data).

---

### س 9: لماذا يعتبر Data Validation جزءًا أساسيًا من هندسة البيانات؟
**الجواب**:
1. **منع مبدأ "المدخلات السيئة تؤدي لمخرجات سيئة" (Garbage In, Garbage Out)**: تمرير درجات أو معدلات خاطئة لنماذج تعلم الآلة أو تقارير الأعمال يؤدي إلى قرارات إدارية كارثية ونماذج ذكاء اصطناعي غير مستقرة ومتحيزة.
2. **الكشف المبكر عن تدهور البيانات وتغير المخطط (Schema Drift & Data Drift)**: يضمن التحقق اكتشاف التغيرات غير المتوقعة في بنية بيانات المصادر قبل وصولها للمستودع النهائي.
3. **بناء الثقة في أصول البيانات (Data Reliability)**: يمنح مستهلكي البيانات (محللي البيانات وعلماء الذكاء الاصطناعي) يقيناً تاماً بأن البيانات المنشورة تلبي كافة المعايير النظامية والأكاديمية المعتمدة.

---

### س 10: كيف يمكن تطوير Pipeline ليعمل بشكل دوري وآلي؟
**الجواب**:
1. **أدوات إدارة وتنسيق التدفقات (Workflow Orchestration Engines)**: استخدام أدوات احترافية مثل **Apache Airflow**، أو **Prefect**، أو **Dagster** لتعريف الـ Pipeline كـ Directed Acyclic Graph (DAG)، مما يتيح الجدولة التلقائية، وإعادة المحاولة عند الفشل (Retries)، وإرسال تنبيهات بريدية أو عبر Slack.
2. **حاويات Docker وجدولة مهام السحابة (Containerization & Cloud Cron)**: حزم التطبيق داخل Docker Container وتشغيله عبر **Kubernetes CronJobs** أو خدمات Serverless مثل **AWS ECS Scheduled Tasks** أو **GCP Cloud Run Jobs**.
3. **البنية المعتمدة على الأحداث (Event-Driven Architecture)**: إطلاق تشغيل الـ Pipeline تلقائياً عند وصول ملف جديد إلى حوض تخزين سحابي (مثل S3 أو GCS Bucket) عبر Webhooks أو Cloud Functions.

---

### س 11: كيف يمكن جعل Pipeline يتعامل مع ملايين السجلات؟
**الجواب**:
1. **المعالجة الموزعة (Distributed Computing)**: الانتقال من المعالجة الأحادية إلى أطر العمل الموزعة مثل **Apache Spark** (عبر PySpark) أو **Dask** لمعالجة وتقسيم البيانات عبر عنقود من الأجهزة (Cluster).
2. **المعالجة على دفعات وتجزئة البيانات (Chunking / Batch Streaming)**: قراءة البيانات على دفعات باستخدام خاصية `chunksize` في Pandas أو DuckDB، مما يحافظ على استهلاك الذاكرة العشوائية (RAM) في حدود ثابتة.
3. **استخدام صيغ تخزين عمودية عالية الكفاءة**: استبدال ملفات CSV بصيغة **Parquet** أو **Delta Lake**، والتي توفر ضغطاً عالياً للبيانات وتدعم القراءة الجزئية وتخطي البيانات (Columnar Storage & Partition Pruning).
4. **دفع الحسابات لقواعد البيانات (ELT Approach)**: استخراج البيانات وتحميلها أولاً إلى مستودع سحابي عالي الأداء (مثل BigQuery أو Snowflake أو ClickHouse) وإجراء عمليات التحويل الضخمة داخله باستخدام محرك SQL الموزع.

---

### س 12: ما الفرق بين Batch Processing و Streaming Processing؟
**الجواب**:
| وجه المقارنة | المعالجة على دفعات (Batch Processing) | المعالجة الآنية / المتدفقة (Streaming Processing) |
| :--- | :--- | :--- |
| **طبيعة البيانات** | بيانات محددة ومجمعة مسبقاً (Bounded Dataset). | بيانات غير محدودة ومستمرة في التدفق (Unbounded Stream). |
| **زمن الاستجابة (Latency)** | يتراوح بين دقائق إلى ساعات أو أيام (High Latency). | في أجزاء من الثانية إلى ثوانٍ معدودة (Near Real-Time). |
| **آلية المعالجة** | جدولة زمنية دورية (مثل كل ساعة أو نهاية اليوم). | معالجة فورية لكل حدث بمجرد وقوعه (Event-by-Event / Micro-batches). |
| **التقنيات الشائعة** | Apache Spark, dbt, SQL Warehouses, Airflow. | Apache Kafka, Apache Flink, Spark Streaming. |
| **حالات الاستخدام** | التقارير الدورية، كشوف الرواتب، التدريب الدوري للنماذج. | كشف الاحتيال المالي، مراقبة أنظمة IoT، أنظمة التوصية الحية. |

---

### س 13: كيف تمت إضافة مصدرين جديدين (MongoDB و Web Scraper) دون تعقيد الـ Pipeline؟
**الجواب**:
- الاعتماد على الفئة الأساسية `BaseSource` والـ `SourceRegistry`، بحيث يُسجَّل أي مصدر جديد بملف واحد فقط داخل `app/sources/` دون تعديل منطق التحويل أو التحقق أو التخزين.
- الالتزام بنفس عقد الواجهة: `extract()` تُرجع `DataFrame` (أو تُحوَّل إليه في `main.py`)، و `get_fingerprint()` تدعم المعالجة التزايدية.
- استخدام بيانات احتياطية محلية (`mock_fallback_path` للـ MongoDB و `fallback_html_path` للـ Web Scraper) لضمان عمل الـ Pipeline حتى في حال انقطاع الاتصال بالشبكة أو الخدمة الخارجية.
- إضافة قسم إعدادات مستقل في `config.yaml` لكل مصدر (`mongodb` و `web_scraper`) مع دعم التشغيل/الإيقاف عبر مفتاح `enabled`.

## Code license and data rights

The [MIT License](LICENSE) applies only to the original Python source code and tests. It does not cover any student records or datasets, checked-in sample data, databases, logs, generated exports, or third-party materials. A code license does not grant permission to use or redistribute those materials.

See [Contributing and attribution](CONTRIBUTING.md) for safe fixture and contribution guidance.
