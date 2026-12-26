# הערות עבודה

## שלב A1: כתובת השרת בלקוח

**מה נבנה:** הפונקציה `ask_address` בקובץ `client.py`. אם בשורת הפקודה יש IP ופורט (`python client.py 192.168.1.20 50505`), הלקוח משתמש בהם. אחרת הוא שואל את המשתמש, ולחיצה על Enter נותנת 127.0.0.1 ו־50505.

**למה:** בסעיף 2 בתרגיל כתוב שהלקוח מקבל מהמשתמש כתובת IP ופורט. קודם הכתובת הייתה כתובה בקוד (`PROTOCOL_IP` ב־`message_protocol.py`), ואי אפשר היה להתחבר לשרת של קבוצה אחרת בלי לשנות קוד. הקבוע `PROTOCOL_IP` נמחק.

**בדיקה:** הרצנו שרת עם וקטור הבדיקה (1,010,100,000–1,010,102,000) ולקוח פעמיים: פעם עם Enter ופעם עם כתובת בשורת הפקודה. בשתי הפעמים הלקוח מצא את 1010101010 וקיבל STOP.

## שלב B1: כמה לקוחות בו־זמנית

**מה נבנה:**
- `server.py`, הפונקציה `Server.run`: לכל לקוח שמתחבר נפתח Thread חדש שמריץ את `handle_client`. כך השרת לא מחכה שלקוח אחד יסיים לפני שהוא מקבל את הבא.
- `message_protocol.py`, המחלקה `Connection`: לכל חיבור יש buffer משלו. קודם היה buffer אחד לכל השרת (`self.buffer`), ושני Threads היו מערבבים בו בתים של לקוחות שונים.
- `job_manager.py`, המחלקה `JobManager`: כל מצב המשימות נמצא רק כאן, ויש לה Lock אחד (`self._lock`). אף קוד אחר לא נוגע במילון `_jobs`. בחלק ג נחליף את הפנים שלה במסד נתונים, והשרת לא ישתנה.
- `JobManager.assign`: הבחירה של משימה WAITING והסימון שלה כ־ASSIGNED קורים בתוך אותו `with self._lock`. לכן שני Threads לא יכולים לבחור את אותה משימה.
- מצבי משימה: WAITING, ASSIGNED, DONE, FOUND. כל המשימות נוצרות מראש במצב WAITING.

**למה Lock:** בלי Lock, שני Threads יכולים לקרוא "משימה 5 פנויה" באותו רגע, ושניהם יסמנו אותה כשלהם. זה Race Condition. ה־Lock הופך את "בדוק וסמן" לפעולה אחת.

**בדיקות (`tests/part_b_checks.py`):**
- `lock`: חמישים Threads מבקשים משימה באותו רגע בדיוק (Barrier). כל אחת מ־30 המשימות ניתנה פעם אחת בלבד.
- `three`: שלושה לקוחות אמיתיים עובדים יחד על 20 משימות. בלוג השרת המשימות מתחלפות בין החיבורים (2, 3, 4), אין משימה שניתנה לשני חיבורים יחד, ואין חור בטווח.

**תקלה אמיתית שמצאנו:** בבדיקה הראשונה של שלושה לקוחות, הסקריפט שקורא את הלוג נכשל ב־JSONDecodeError. כשבדקנו את השורה, ראינו ששתי הודעות משני Threads נכתבו על אותה שורה: `...}[2] -> {...`. הסיבה: `print` כותב את הטקסט ואת ירידת השורה בשתי פעולות, ו־Thread אחר יכול להיכנס באמצע. הפתרון: הפונקציה `log` ב־`message_protocol.py` מדפיסה בתוך Lock משלה.

## שלב B2: ניתוקים וחכירה (lease)

**מה נבנה:**
- `server.py`, `Server.handle_client`: כל הלולאה של הלקוח (`serve_client`) נמצאת בתוך `try`, וב־`finally` קוראים ל־`self.jobs.release(conn_id)`. ‏`finally` רץ בכל דרך יציאה: הלקוח סגר, הלקוח נהרג, נשלחה הודעה לא תקינה, או שקרתה חריגה.
- `job_manager.py`, `JobManager.release`: כל משימה ASSIGNED של החיבור חוזרת ל־WAITING, ו־`attempts` עולה ב־1 (בפונקציה `_back_to_waiting`).
- `server.py`, `Server.reaper`: ‏Thread שרץ כל שנייה וקורא ל־`JobManager.release_expired`. משימה ASSIGNED ש־`lease_until` שלה עבר חוזרת ל־WAITING. זה מטפל בלקוח שנעלם בלי לסגור את החיבור, כי TCP לפעמים לא מרגיש בזה דקות.
- `Server.handle_progress` ו־`JobManager.progress`: הודעת PROGRESS מזיזה את `lease_until` ל"עכשיו + lease_seconds".
- `JobManager._held_by`: הודעות DONE,‏ PROGRESS ו־FOUND מתקבלות רק מהחיבור שמחזיק את המשימה, ורק כשהיא במצב ASSIGNED. אחרת התשובה היא UNKNOWN_JOB, והמשימה לא משתנה. כך DONE מאוחר של לקוח שהמשימה שלו כבר פקעה לא מסמן משימה של מישהו אחר.

**בדיקות (`tests/part_b_checks.py`):**
- `killed`: לקוח אמיתי באמצע משימה גדולה נהרג עם `taskkill /F /T`. השרת כתב `[2] released job-000001`, והלקוח הבא קיבל את job-000001.
- `error_exit`: לקוח שולח 5000 בתים בלי ירידת שורה ונזרק עם INVALID_MESSAGE. ה־`finally` עדיין שחרר את המשימה שלו.
- `silent`: לקוח מקבל משימה ושותק, עם lease של 2 שניות. ה־reaper שחרר אותה, ולקוח אחר קיבל אותה. ‏DONE מאוחר של הלקוח השותק קיבל UNKNOWN_JOB.
- `progress`: עבודה של 6 שניות עם lease של 2 שניות ו־PROGRESS כל שנייה. המשימה לא שוחררה. ‏PROGRESS ו־FOUND מלקוח זר קיבלו UNKNOWN_JOB.

**תקלה אמיתית:** בפעם הראשונה בדיקת `killed` נכשלה, כי היא מצאה שני שחרורים של job-000001. בדקנו בלוג ומצאנו שהשני הגיע מהלקוח הבא, שסגר את החיבור בסוף הבדיקה כשהוא עדיין מחזיק את המשימה. השרת עבד נכון, והבדיקה הייתה שגויה. תיקנו אותה כך שתבדוק גם איזה חיבור שחרר.

## שלב B3: ‏WAIT וסוף העבודה

**מה נבנה:**
- `job_manager.py`, `JobManager.assign`: אם אין משימה WAITING אבל יש משימה ASSIGNED אצל לקוח אחר, התשובה היא WAIT. ‏NO_MORE_WORK נשלח רק כשאין WAITING וגם אין ASSIGNED. הסיבה: משימה ASSIGNED עלולה עוד לחזור לתור, אם הלקוח שלה ייפול או אם ה־lease שלה יפקע.
- `server.py`, `handle_request_work`: שולח WAIT עם `retry_after_ms = 1000` (הקבוע `RETRY_AFTER_MS`).
- `message_protocol.py`: הפונקציות `wait` ו־`progress`, שבונות את ההודעות.
- `client.py`, `Client.run`: כשמגיע WAIT, הלקוח ישן `retry_after_ms` אלפיות שנייה ושולח שוב REQUEST_WORK. החיבור נשאר פתוח.

**בדיקות:**
- `wait`: שני טווחים. ‏a ו־b מחזיקים אותם, ו־c מקבל WAIT. אחרי ש־a שולח DONE, ‏c עדיין מקבל WAIT, כי b מחזיק משימה. אחרי ש־b מתנתק, ‏c מקבל את המשימה של b, מסיים אותה ומקבל NO_MORE_WORK.
- `client_wait`: לקוח שותק מחזיק את המשימה היחידה, עם lease של 3 שניות. הלקוח האמיתי קיבל WAIT ארבע פעמים, ואחרי שה־lease פקע קיבל את המשימה, שלח DONE, קיבל NO_MORE_WORK ויצא עם קוד 0.

## שלב B4: ‏STOP לכולם

**מה נבנה:**
- `server.py`: המילון `self.connections` מחזיק `{conn_id: Connection}` ומוגן ב־`self.connections_lock`. חיבור נוסף ב־`run` ונמחק ב־`finally` של `handle_client`.
- `Server.broadcast_stop`: מעתיקים את רשימת החיבורים בתוך ה־Lock (`list(self.connections.values())`), ושולחים STOP **מחוץ** ל־Lock. אם שולחים בתוך ה־Lock ולקוח אחד איטי (ה־buffer שלו מלא ו־`sendall` נתקע), כל השרת נתקע: אף לקוח חדש לא יוכל להתחבר ואף לקוח לא יוכל להתנתק. ‏OSError של חיבור שכבר נסגר נתפס, כדי שלקוח שנפל לא יעצור את השליחה לאחרים.
- `message_protocol.py`, `Connection.send_lock`: ‏Lock סביב `sendall`. עכשיו שני Threads יכולים לשלוח לאותו לקוח: ה־Thread של הלקוח עצמו, וה־Thread ששולח STOP לכולם. בלי ה־Lock, הבתים של שתי ההודעות היו יכולים להתערבב.
- אחרי FOUND, ‏`JobManager.assign` מחזיר STOP לכל REQUEST_WORK.

**סדר Locks (בלי Deadlock):** בתוך `send_lock` קוראים ל־`log`, שלוקח את `_print_lock`. אף פעם לא לוקחים `send_lock` כשמחזיקים `_print_lock`, ולכן אין מעגל המתנה.

**בדיקות:**
- `stop`: שלושה לקוחות מחזיקים משימות, ואחד שולח FOUND נכון. כל השלושה קיבלו STOP עם המספר, ולקוח שהתחבר אחר כך וביקש עבודה קיבל STOP.
- `send_lock`: שני Threads שולחים 40 הודעות ארוכות על אותו חיבור, דרך socket מדומה שכותב חתיכות של 50 בתים. עם ה־Lock: 0 שורות שבורות. לשם הדגמה בלבד הורדנו את ה־Lock, ואז היו 4 שורות שבורות.

## שלב B5: הלקוח

**מה נבנה (`client.py`):**
- **Pool אחד לכל הריצה:** נוצר פעם אחת ב־`if __name__ == "__main__"` עם `initializer=init_worker` ו־`initargs=(stop_event, results)`. ‏`init_worker` שומר את ה־Event ואת ה־Queue במשתנים גלובליים של כל Process עובד. ב־Windows אי אפשר לשלוח Event או Queue כפרמטר רגיל של משימה, אבל מותר להעביר אותם ב־initializer, כשה־Process נוצר.
- **`search_part`:** כל עובד בודק תת־טווח קטן. כל 10,000 מספרים (`CHECK_EVERY`) הוא בודק את `_stop_event`, ואם הוא דלוק, הוא עוצר. בסוף הוא שולח ל־Queue תוצאה אחת: `(job_id, start, end, status, number)`, כש־status הוא DONE,‏ FOUND או STOPPED. מי שמוצא את המספר מדליק את ה־Event, ושאר העובדים עוצרים.
- **`Client.work_on`:** מחלק את המשימה לתת־טווחים של עד 100,000 מספרים, ולפחות פי 4 ממספר ה־Processes. כך כל הליבות עובדות, ואפשר לעצור מהר. התוצאות נאספות מה־Queue, ותוצאה עם `job_id` אחר מהמשימה הנוכחית לא נספרת. הלולאה מחכה לתוצאה מכל תת־טווח, גם אחרי עצירה, ולכן ה־Queue מתרוקן ואף עובד לא נתקע עם נתונים שלא נקראו.
- **`Client.listen`:** ‏Thread נפרד שקורא מהשרת כל הזמן, גם בזמן החישוב. כשמגיע STOP, או שהחיבור נסגר, הוא מדליק את ה־Event, והעובדים עוצרים באמצע. ההודעות עוברות ל־Thread הראשי דרך `self.inbox` (‏`queue.Queue`).
- **PROGRESS:** בזמן החישוב נשלח PROGRESS כל `min(20, lease_seconds / 3)` שניות, כלומר לפחות פעם ב־20 שניות, וגם מספיק פעמים לפני שה־lease נגמר.
- **סיום:** ב־`finally` נקראים `pool.close()` ו־`pool.join()`. ‏`join` מחכה שכל העובדים באמת יסתיימו.
- **ERROR UNKNOWN_JOB** (למשל על DONE מאוחר) לא עוצר את הלקוח. הוא מדפיס ומבקש משימה הבאה.
- אם אין חיבור לשרת, הלקוח מדפיס הודעה ברורה ולא קורס עם traceback.

**בדיקות:**
- `found`: שלושה לקוחות אמיתיים, ו־1,080,000,000 נמצא אצל אחד מהם. כל השלושה קיבלו STOP, ושניים מהם עצרו באמצע משימה. בזמן הריצה ראינו 60 Processes עובדים (3 × 20). אחרי היציאה לא נשאר אף Process, וכל הלקוחות יצאו עם קוד 0. הבדיקה רצה שלוש פעמים ועברה בכל אחת.
- `progress_real`: משימה של 150 מיליון מספרים עם lease של 3 שניות. החישוב לקח 11 עד 68 שניות, לפי העומס על המחשב באותו רגע. בכל הריצות המשימה לא שוחררה, והלקוח שלח PROGRESS בערך כל שנייה.

**תקלות אמיתיות שמצאנו:**
1. **פורט חסום ב־Windows:** הבדיקות בחרו פורט אקראי, ופעם אחת השרת נכשל ב־`PermissionError: [WinError 10013]`. מצאנו את זה בלוג של השרת. ‏Windows שומר טווחי פורטים, ואי אפשר להאזין עליהם. הפתרון: `free_port` ב־`tests/helpers.py` מבקש פורט פנוי ממערכת ההפעלה (bind לפורט 0).
2. **הלקוח קרס עם traceback כשלא היה שרת** (ConnectionRefusedError). הוספנו טיפול ב־`Client.run`.
3. **ספירת Processes בבדיקה:** בהתחלה הבדיקה ראתה 0 עובדים. בדקנו ומצאנו ש־`python` של ה־`.venv` הוא קובץ מעטפת (launcher) שמפעיל את Python האמיתי כתהליך בן. לכן העובדים הם "נכדים" של התהליך שהבדיקה הפעילה. אחר כך מצאנו שהדגימה דרך PowerShell איטית מדי ומפספסת לקוחות שמסיימים מהר. הפתרון: חיפוש כל ה־Processes ששורת הפקודה שלהם מכילה `multiprocessing` (`pool_workers` ב־`tests/helpers.py`).

## שלב B6: בדיקה של כל חלק ב

מריצים: `cd tests` ואז `python part_b_checks.py`. ‏17 מתוך 17 בדיקות עברו. כל בדיקה מפעילה שרת אמיתי בתהליך נפרד, על פורט פנוי, עם לוג בתיקייה זמנית.

| בדיקה | תוצאה |
|---|---|
| שלושה לקוחות יחד (`three`) | ‏20 משימות, אף טווח לא ניתן פעמיים באותו זמן, אין חור |
| לקוח נהרג באמצע (`killed`) | ‏`[2] released job-000001`, הלקוח הבא קיבל את job-000001 |
| לקוח שותק עם lease קצר (`silent`) | ה־reaper שחרר את המשימה, ולקוח אחר קיבל אותה |
| משימה ארוכה מה־lease, עם PROGRESS (`progress`, `progress_real`) | לא שוחררה. במשימה של 150 מיליון מספרים עם lease של 3 שניות נשלחו PROGRESS כל שנייה |
| לקוח אחד מוצא (`found`) | ‏3 מתוך 3 קיבלו STOP. ‏60 Processes רצו, ו־0 נשארו אחרי היציאה |
| זרימת חלק א (`part_a`) | וקטור הבדיקה, ניסוי 1 (מציאה במשימה 3) וניסוי 2 (הלקוח השני ממשיך ממשימה 4) עברו |

### איפה כל מנגנון בקוד

- **Lock (בשרת):**
  - `JobManager._lock` (‏`job_manager.py:15`): כל פעולה על משימות נעשית בתוך `with self._lock`. הכי חשוב ב־`assign` (שורה 34): הבחירה של משימה WAITING והסימון שלה כ־ASSIGNED הם פעולה אחת.
  - `Server.connections_lock` (‏`server.py:57`): מגן על מילון החיבורים.
  - `Connection.send_lock` (‏`message_protocol.py:104`): שתי הודעות לא מתערבבות על אותו socket.
- **Event (בלקוח):** ‏`stop_event` (‏`client.py:229`). מדליקים אותו בשלושה מקרים: עובד שמצא את המספר (שורה 53), ‏Thread ההאזנה כשמגיע STOP או כשהחיבור נסגר (שורות 104 ו־108), וה־`finally` של `run` (שורה 181). העובדים בודקים אותו כל 10,000 מספרים (שורה 48).
- **Queue (בלקוח):** ‏`results` (‏`client.py:230`). כל עובד שולח בו תוצאה אחת לכל תת־טווח (שורות 49–55), עם `job_id`. ה־Thread הראשי קורא ממנו ב־`work_on`.
- **join (בלקוח):** ‏`pool.close()` ואחריו `pool.join()` (‏`client.py:235-236`): מחכים שכל העובדים יסתיימו לפני היציאה. ‏`listener.join(timeout=2)` מחכה ל־Thread ההאזנה.

### איך נמנעים מבעיות

- **Race Condition:** כל קריאה ושינוי של משימה נעשים בתוך אותו Lock, ולכן אין רגע שבו שני Threads רואים "משימה פנויה" ושניהם לוקחים אותה. ‏`_held_by` בודק בתוך ה־Lock שהמשימה עדיין ASSIGNED ושייכת לחיבור הזה. לכן DONE מאוחר וה־reaper לא יכולים שניהם לשנות את אותה משימה.
- **Deadlock:** לא מחזיקים Lock בזמן פעולת רשת. ‏`broadcast_stop` מעתיק את רשימת החיבורים בתוך ה־Lock ושולח מחוץ לו. ‏`JobManager` לא שולח שום דבר ברשת. יש רק סדר אחד בין Locks: `send_lock` ואז `_print_lock`, ואף פעם לא בסדר ההפוך.
- **Starvation:** כל פעולה בתוך Lock קצרה (לולאה על מילון בזיכרון), ולכן אף Thread לא מחכה הרבה זמן. לקוח שלא מקבל עבודה מקבל WAIT ומנסה שוב, ולא נשאר בלי תשובה. משימה של לקוח שנפל או נעלם חוזרת לתור (finally או reaper), ולכן היא לא "תקועה" אצלו לנצח.

### תצפית על מהירות (לא תקלה בקוד)
בסביבה שבה הרצנו את הבדיקות, ‏Process אחד בודק בערך 0.65 מיליון מספרים בשנייה. גם עם 4, ‏10 או 20 Processes, המהירות הכוללת נעצרת בערך ב־2.3 מיליון מספרים בשנייה, כלומר האצה של פי 3.3–3.7 בלבד. זה קרה באותה מידה גם בקוד הישן של חלק א (`search_parallel` עם `starmap`), ולכן זה לא בגלל השינויים בלקוח. נראה שהסביבה מגבילה את המעבד לתהליכים שהופעלו ממנה (ה־affinity מלא, כל 20 המעבדים). **צריך למדוד שוב בטרמינל רגיל** (`python timing.py`) ולצלם את מנהל המשימות.

# חלק ג

## שלב C1: ‏protocol.py

**מה נבנה:**
- `protocol.py`: מילאנו את השלד של המורה. לא שינינו אף שם, קבוע, ‏`REQUIRED_FIELDS` או חתימה. השינוי היחיד מחוץ לגופי הפונקציות הוא `import socket`, שנדרש ל־`close`.
  - `validate_message` בודקת לפי הסדר שבתיעוד: מילון, ואז גרסה, ואז סוג, ואז שדות. הבדיקה היא `type(x) is not int` ולא `isinstance`, כי ב־Python ‏`True` נחשב גם `int`, ואסור ש־`processes=True` יעבור.
  - `Connection.receive`: צוברים בתים ב־`self._buffer` עד שמגיע `\n`. מה שנשאר אחרי השורה נשאר ב־buffer לקריאה הבאה. כך הודעה שמגיעה בכמה חלקים מתקבלת שלמה, ושתי הודעות ב־recv אחד נקראות אחת אחרי השנייה. אם יש 4096 בתים בלי `\n`, נזרק ProtocolError עם INVALID_MESSAGE.
  - `Connection.send_message`: ‏`sendall` בתוך `_send_lock`.
  - `Connection.close`: קודם `shutdown` ואז `close`, כדי ש־Thread שתקוע ב־`recv` על אותו socket יתעורר. זה נדרש כשהשרת חוסם משתמש מ־Thread אחר (C7).
- `message_protocol.py` נקרא עכשיו `protocol_v1.py`. הוא נשאר לתיעוד בלבד, ואף קובץ לא מייבא אותו.
- `server.py` ו־`client.py` משתמשים רק ב־`protocol.Connection` ו־`make_message`. כל ההודעות בגרסה 2.
- `common/log.py`: הפונקציה `log` מדפיסה בתוך Lock, ו־`describe` מציגה הודעה ושמה `***` במקום `username` ו־`password`. כך שם משתמש וסיסמה לא מופיעים אף פעם בפלט.

**בדיקות:**
- `python test_protocol.py`: ‏`Ran 20 tests ... OK`.
- הודעת HELLO בגרסה 1 קיבלה `ERROR UNSUPPORTED_VERSION`.
- כל 17 בדיקות חלק ב עברו שוב, הפעם עם פרוטוקול גרסה 2.
- חיפוש בקוד: מחוץ ל־`protocol.py` אין `recv`,‏ `sendall`,‏ `json.dumps` או `json.loads`. (‏`self.send` בשרת ובלקוח היא פונקציה שלנו, שקוראת ל־`make_message` ול־`Connection.send_message`.)

## שלב C2: קובץ קונפיגורציה

**מה נבנה:**
- `server_config.json`: בדיוק המפתחות של סעיף ג2: ‏host,‏ port,‏ admin_port,‏ db_path,‏ target_hash,‏ search_start,‏ search_end,‏ chunk_size,‏ lease_seconds.
- `common/config.py`, `load_config`: קורא את הקובץ עם `json.load` (מותר, כי זה קובץ הגדרות ולא הודעת פרוטוקול). הוא בודק שכל מפתח קיים ומהטיפוס הנכון, ושהטווח, ‏chunk_size ו־lease_seconds הגיוניים. אחרת הוא נכשל עם הודעה ברורה. ‏`admin_web.py` ישתמש באותה פונקציה.
- `server.py`: ‏`Server(config)` לוקח את כל הערכים מהקונפיגורציה, ואין בקוד חתימה, טווח, פורט, כתובת, גודל משימה או lease. אפשר לתת קובץ אחר: `python server.py my_config.json`.
- `local_ips` ב־`server.py`: בעלייה השרת מדפיס את כתובות ה־IP של המחשב ואת הפורט, כדי שאפשר יהיה לכתוב אותן על הלוח.

**בדיקות:**
- קובץ בלי `lease_seconds` ועם `"port": "x"` נדחה: `'port' is missing or is not int`.
- בעלייה הודפס: `Clients can connect to: 192.168.1.221 54009`.
- בדיקות חלק ב (`part_a`,‏ `three`,‏ `silent`,‏ `stop`) עברו, כשכל שרת עולה מקובץ קונפיגורציה זמני.
- חיפוש בקוד: אין חתימה, טווח, פורט או קובץ מסד כתובים ב־`server.py`,‏ `client.py` או `job_manager.py`. בלקוח יש רק ברירת מחדל ללחיצה על Enter (‏127.0.0.1 ו־50505), כמו שהמפרט מתיר.

## שלב C3: בסיס הנתונים

**מה נבנה:**
- **מודלים** (‏SQLAlchemy 2.0, בתיקייה `models/`): ‏`User` (‏users), ‏`UserSession` (‏sessions, ‏`models/session.py`), ‏`Job` (‏jobs) ו־`Command` (‏commands).
  - הם תואמים בדיוק לסעיף ג3: הטיפוסים, המפתחות הראשיים, המפתחות הזרים, ‏UNIQUE על `username_hash`, ‏CHECK עם שמות (למשל `ck_jobs_status`), וברירות מחדל גם ב־Python (‏`default=`) וגם ב־SQL (‏`server_default`).
  - קראנו למחלקה `UserSession` ולא `Session`, כדי לא להתבלבל עם `Session` של SQLAlchemy.
  - ‏`Integer` ו־`String` מיובאים מ־`sqlalchemy`.
  - `models/__init__.py` מייבא את כל ארבעת המודלים במקום אחד, וכך `create_all` מכיר אותם.
- **`common/db.py`, המחלקה `Database`:** המקום היחיד שבו נוצר engine. ‏`server.py`,‏ `admin_web.py` ו־`create_admin.py` כולם משתמשים בה.
  - `connect_args={"timeout": 5}`: אם המסד נעול, מחכים עד 5 שניות במקום להיכשל מיד.
  - `NullPool`: כל `session()` פותח חיבור חדש וסוגר אותו בסוף, ולכן חיבור לא עובר בין Threads אף פעם.
  - `_on_connect` (אירוע `connect`): בכל חיבור חדש `PRAGMA foreign_keys = ON`, אחרת SQLite לא בודק מפתחות זרים. בנוסף `isolation_level = None`, שמכבה את ניהול הטרנזקציות האוטומטי של `sqlite3`.
  - `_on_begin` (אירוע `begin`): אנחנו שולחים `BEGIN` בעצמנו. ב־`db.immediate()` נשלח `BEGIN IMMEDIATE`, ובכל מקום אחר `BEGIN` רגיל.
  - `init_db`: מפעיל `PRAGMA journal_mode = WAL` פעם אחת, על חיבור גולמי מחוץ לטרנזקציה, ובודק שהתשובה היא `wal`. אחר כך `create_all`.

**למה צריך את האירועים:** המודול `sqlite3` של Python לא פותח טרנזקציה לפני SELECT, אלא רק לפני UPDATE. בבדיקה `trace` ראינו בדיוק את זה, ב־SQL שבאמת נשלח ל־SQLite:
- engine רגיל: `SELECT`, ואז `BEGIN`, ואז `UPDATE`. כלומר ה־SELECT רץ **מחוץ** לטרנזקציה, ושני לקוחות יכולים לקרוא את אותה משימה WAITING.
- ה־engine שלנו: `BEGIN IMMEDIATE`, ואז `SELECT`, ואז `UPDATE`, ואז `COMMIT`. ‏`BEGIN IMMEDIATE` לוקח את נעילת הכתיבה עוד לפני הקריאה.

**בדיקות (`tests/part_c_checks.py`):**
- `ddl`: פלט CREATE TABLE של ארבע הטבלאות, זהה למפרט (‏VARCHAR במקום TEXT).
- `pragmas`: ‏`foreign_keys=1`,‏ `journal_mode=wal`.
- `begin_log` ו־`trace`: יומן ה־SQL מראה `BEGIN IMMEDIATE` לפני ה־SELECT.
- `writers`: ‏Thread ראשון פותח `BEGIN IMMEDIATE`, עושה רק SELECT וישן 1.5 שניות. ‏Thread שני חיכה 1.59 שניות, עד שהראשון סיים.
- `defaults`: ‏is_admin=0,‏ is_blocked=0,‏ task_type='md5',‏ status='WAITING',‏ attempts=0, ופקודה PENDING. גם מ־Python וגם מ־INSERT ב־SQL.
- `rejections`: ‏10 מתוך 10 נדחו: סטטוס לא חוקי, ‏range_end < range_start, מפתח זר שלא קיים (session_id, ‏user_id ו־created_by), פקודה לא חוקית, ‏is_admin=2, אותו username_hash פעמיים, ו־target חסר.

**תקלות אמיתיות (בבדיקות, לא בקוד):**
1. הבדיקה של יומן ה־SQL נכשלה, כי השורה הראשונה הייתה `BEGIN (implicit)`. בדקנו ומצאנו שזו שורת יומן של SQLAlchemy, שלא נשלחת למסד. השורה שאחריה הייתה `BEGIN IMMEDIATE`. כדי לוודא, הוספנו את בדיקת `trace`, שמראה את ה־SQL האמיתי דרך `set_trace_callback`.
2. בדיקת שני הכותבים נכשלה, ונראה כאילו השני לא חיכה (0.30 שניות). הסיבה: רשמנו את הזמן מיד אחרי `s.begin()`, אבל SQLAlchemy פותח את החיבור ושולח `BEGIN` רק בשאילתה הראשונה. אחרי שהזזנו את מדידת הזמן אחרי השאילתה, השני חיכה 1.59 שניות.

## שלב C4: הרשמה והתחברות

**מה נבנה:**
- `common/passwords.py`:
  - `md5_hex(text)`: גיבוב MD5. ‏`username_hash = md5_hex(username)`, בלי מלח, כדי שאפשר יהיה לחפש לפיו (`WHERE username_hash = ?`).
  - `new_password_hash`: מלח אקראי `os.urandom(16).hex()` לכל משתמש, ו־`password_hash = md5_hex(salt + password)`.
  - `password_matches`: משווה עם `hmac.compare_digest`, השוואה שלוקחת תמיד אותו זמן.
  - `valid_username`: ‏3–20 אותיות אנגליות, ספרות או `_`. ‏`valid_password`: לפחות 6 תווים.
- `user_manager.py`, המחלקה `UserManager`:
  - `register`: מכניסה ישר את השורה ולא בודקת קודם אם השם פנוי. אם השם כבר קיים, ה־UNIQUE של `username_hash` דוחה את השורה, ואנחנו תופסים `IntegrityError` ומחזירים USERNAME_TAKEN. אם היינו בודקים קודם, שני לקוחות היו יכולים לשמוע "פנוי" באותו רגע, ושניהם היו נרשמים.
  - `login`: בתוך טרנזקציה אחת. משתמש שלא קיים, או סיסמה שגויה, מחזירים את אותו BAD_LOGIN, כדי לא לגלות לפורץ איזה שמות קיימים. משתמש חסום מקבל BLOCKED, ולא נוצרת שורה ב־sessions. התחברות מוצלחת יוצרת שורה ב־sessions עם ה־IP, הפורט, ‏`client_name` ו־`processes` מה־HELLO, ומעדכנת `last_login_at`. ‏BLOCKED נבדק רק אחרי שהסיסמה נכונה, כך שמי שלא יודע את הסיסמה לא מגלה שהמשתמש חסום.
  - `close_session`: ממלאת `disconnected_at`. ‏`close_open_sessions`: בעליית השרת סוגרת חיבורים שנשארו פתוחים מהריצה הקודמת.
  - `admin_id`: בודקת מנהל באותה דרך בדיוק, בשביל Flask.
- `server.py`: ‏`state` לכל חיבור, עם `hello` ו־`session_id`. ‏REGISTER ו־LOGIN מותרים רק אחרי HELLO. ‏REQUEST_WORK,‏ PROGRESS,‏ DONE ו־FOUND לפני LOGIN_OK מקבלים NOT_LOGGED_IN. מילון החיבורים הוא עכשיו `{session_id: Connection}`, ו־JobManager מקבל `session_id` כבעלים של משימה.
- `create_admin.py`: שואל שם, ושואל סיסמה פעמיים עם `getpass`, כך שהסיסמה לא מוצגת. הוא יוצר משתמש עם `is_admin = 1`. אין דרך להירשם כמנהל דרך הפרוטוקול.
- `client.py`: הוספנו שאלה אם להירשם, שם משתמש, וסיסמה עם `getpass`. הלקוח שולח REGISTER (אם ביקשו) ו־LOGIN לפני REQUEST_WORK. בשלב C6 נעביר את זה למחלקה בלי `print`.

**בדיקות (`tests/part_c_checks.py`):**
- `register`: עבודה לפני התחברות נתנה NOT_LOGGED_IN. הרשמה נתנה REGISTERED, ואותו שם שוב נתן USERNAME_TAKEN. שם קצר, שם עם תווים אסורים ו־`' OR 1=1 --` נתנו INVALID_USERNAME, וסיסמה של 5 תווים נתנה WEAK_PASSWORD. סיסמה שגויה ושם שלא קיים קיבלו תשובה זהה לגמרי (BAD_LOGIN). אחרי LOGIN נוצרה שורה ב־sessions, ובניתוק התמלא `disconnected_at`.
- `blocked_login`: משתמש חסום קיבל BLOCKED, ומספר השורות ב־sessions לא השתנה.
- `version`: גרסה 1 קיבלה UNSUPPORTED_VERSION. ‏LOGIN לפני HELLO קיבל ERROR, והחיבור נסגר.
- `five`: חמישה Threads נרשמו עם אותו שם באותו רגע (Barrier). אחד קיבל REGISTERED וארבעה קיבלו USERNAME_TAKEN.
- `secrets`: שני משתמשים עם אותה סיסמה קיבלו מלח שונה ו־password_hash שונה. השם והסיסמה לא נמצאים בקבצי המסד (כולל `-wal`) ולא בלוג השרת.
- `create_admin`: נוצרה שורה עם `is_admin = 1`.
- כל בדיקות חלק ב עברו שוב, עם לקוחות שנרשמים ומתחברים.

**תקלה אמיתית (בבדיקה):** בדיקת `secrets` מצאה את "alice_secret" בלוג ובמסד. בדקנו בלוג וראינו שזה ה־`client_name` מה־HELLO, כי בבדיקה נתנו לשם התצוגה ולשם המשתמש אותו ערך. שם התצוגה גלוי לפי המפרט: הוא נשמר ב־sessions כדי שהמנהל ידע מי זה. תיקנו את הבדיקה, כך שתשתמש בשם תצוגה אחר.

## שלב C5: משימות במסד, כמה לקוחות והתאוששות

**מה נבנה (`job_manager.py`):** הממשק של `JobManager` נשאר אותו דבר: `assign`,‏ `progress`,‏ `done`,‏ `found`,‏ `release`,‏ `release_expired` ו־`counts`. בפנים, במקום מילון בזיכרון, יש עכשיו טבלת `jobs`. אין יותר משתנה כמו `next_start`: "איפה עצרנו" היא שאילתה. בעלי משימה הוא `session_id`.

| אירוע | מה קורה במסד | פונקציה |
|---|---|---|
| השרת עולה | אם אין משימות לחתימה הזו, כל הטווחים נכנסים בטרנזקציה אחת (executemany). כל ASSIGNED חוזר ל־WAITING עם `attempts+1`, וכל חיבור פתוח נסגר | `_create_missing_jobs`, `_recover`, `UserManager.close_open_sessions` |
| REQUEST_WORK | בתוך `BEGIN IMMEDIATE`: בודקים אם כבר יש FOUND (אז STOP), בודקים `is_blocked` של המשתמש, בוחרים את ה־WAITING הראשון לפי `range_start` ומסמנים אותו ASSIGNED עם `session_id`,‏ `assigned_at` ו־`lease_until`. אם אין WAITING אבל יש ASSIGNED, התשובה WAIT. אחרת NO_MORE_WORK | `assign` |
| DONE | ‏`UPDATE ... WHERE job_id=? AND session_id=? AND status='ASSIGNED'`. אם `rowcount` הוא 0, השרת עונה UNKNOWN_JOB | `done` |
| PROGRESS | אותו תנאי, מעדכן `lease_until`. בנוסף `last_seen_at` בחיבור | `progress`, `_touch` |
| FOUND | בודקים שהמספר בטווח המשימה ושה־MD5 שלו נכון, ואז FOUND עם `found_number`, שוב עם אותו תנאי ו־rowcount | `found` |
| ניתוק | כל ASSIGNED של החיבור חוזר ל־WAITING, ‏`session_id=NULL`,‏ `attempts+1` | `release` (נקרא ב־finally של ה־Thread) |
| ‏reaper | ‏ASSIGNED ש־`lease_until < now` חוזר ל־WAITING עם `attempts+1`. כל UPDATE כולל את המצב, את החיבור ואת `lease_until` | `release_expired` |

**למה תנאי ו־rowcount בכל UPDATE:** ‏DONE וה־reaper יכולים לרוץ על אותה משימה באותו רגע. בגלל התנאי `status='ASSIGNED' AND session_id=?`, רק הראשון ישנה שורה. השני יקבל `rowcount = 0` ויֵדע שהוא הפסיד.

**איזה טרנזקציה איפה:** כל פעולה שקודם קוראת ואחר כך כותבת (`assign`,‏ `found`,‏ `release_expired` ו־`login`) רצה ב־`db.immediate()`. פעולה שמתחילה ישר ב־UPDATE (‏`done`,‏ `progress` ו־`release`) רצה ב־`db.session()` רגיל, כי ה־UPDATE עצמו לוקח את נעילת הכתיבה.

**בדיקות:**
- `lock` (בקובץ של חלק ב, עכשיו עם מסד): חמישים Threads קראו ל־`assign` באותו רגע. כל אחת מ־30 המשימות ניתנה פעם אחת.
- `race`: ‏40 סבבים שבהם DONE וה־reaper יוצאים יחד (Barrier) על אותה משימה. פעם אחת DONE ניצח 11 פעמים, ופעם אחרת 3. בכל הסבבים השורה הייתה נכונה: DONE עם אותו attempts, או WAITING עם attempts+1.
- `progress_db`: ‏`lease_until` זז קדימה, ו־`last_seen_at` התעדכן.
- `two_sessions`: אותו משתמש בשני חיבורים. ניתוק של אחד שחרר רק את המשימה שלו.
- `many_clients`: שלושה לקוחות, לקוח אחד שנהרג ולקוח אחד שותק. כל 40 המשימות הסתיימו כ־DONE. המשימות של הנהרג ושל השותק קיבלו `attempts = 1`. שתי שאילתות הבדיקה מפרק 9 בצ׳קליסט החזירו 0 שורות.
- `restart`: לקוח עשה 3 משימות, לקוח אחר החזיק את משימה 4, והשרת נהרג. אחרי הפעלה מחדש: משימה 4 חזרה ל־WAITING עם `attempts = 1`, החיבור הפתוח נסגר, הלקוח הבא קיבל את job-000004, ונשארו 10 משימות במסד (לא נוצרו פעמיים).

**תקלה אמיתית (בבדיקה):** בגרסה הראשונה של `race`, ה־reaper שחרר את כל 40 המשימות לפני ש־DONE התחיל, כך שלא היה באמת מרוץ ("DONE won 0"). בגרסה השנייה הבדיקה נכשלה, כי משימה שה־reaper החזיר חזרה בסבב הבא (היא ה־WAITING עם הטווח הנמוך ביותר), ולכן המצב הסופי לא התאים לסבב. הפתרון: בכל סבב יוצאים יחד על משימה אחת, ובודקים את השורה מיד אחרי הסבב.

## שלב C6: הלקוח

**מה נבנה (`client.py`):**
- **הלוגיקה במחלקה בלי `input()` ו־`print()`:** ‏`Client` מקבל פונקציה `report`, ושולח אליה כל טקסט שהוא רוצה להראות. בקונסול `main` נותן את `log`, וב־GUI בעתיד אפשר יהיה לתת פונקציה שמוסיפה שורה לחלון. ‏`run` מחזיר תוצאה, למשל `STOP`,‏ `NO_MORE_WORK`,‏ `BAD_LOGIN` או `BLOCKED`. כל השאלות (`ask_address` ו־`ask_credentials`) וכל ההדפסות נמצאות רק ב־`main`.
- **הרשמה והתחברות:** שואלים "Register a new user? [y/N]", שם משתמש, וסיסמה עם `getpass`. השם והסיסמה לא מודפסים: `describe` מציג `***`.
- **BLOCKED:** כשמגיע `ERROR BLOCKED`, ‏`listen` מסמן `self.blocked` ומדליק את ה־Event, ולכן כל ה־Processes עוצרים באמצע. בסוף `main` מדפיס `BLOCKED`.
- **מה שנשאר מחלק ב:** ‏Pool אחד, ‏Event ו־Queue דרך ה־initializer, ‏Thread האזנה, ‏PROGRESS, ו־`close` + `join`.
- **מדידת קצב:** אחרי כל משימה הלקוח מדווח כמה מספרים בשנייה הוא בדק.
- **`timing.py`:** מודד קצב סדרתי וקצב עם כל ה־Processes, ומחשב `chunk_size` מומלץ למשימה של כ־5 שניות (‏`TARGET_SECONDS`).

**מדידה (בסביבה שבה רצו הבדיקות):** סדרתי: 638,982 מספרים בשנייה. ‏20 Processes: ‏2,253,283 מספרים בשנייה (פי 3.53). ההמלצה הייתה `chunk_size = 11,000,000`. כמו שכתבנו בשלב B6, נראה שהסביבה הזו מגבילה את המעבד. **צריך להריץ `python timing.py` בטרמינל רגיל**, ולפי התוצאה לבחור `chunk_size` ב־`server_config.json`. הערך שבקובץ כרגע, 100,000,000, הוא הערך מהמפרט.

**בדיקות (`client_class`):**
- ניתוח הקוד (‏`ast`): במחלקה `Client` אין קריאה ל־`print` או ל־`input`.
- סיסמה שגויה: הלקוח מסתיים עם `Disconnected: BAD_LOGIN`.
- הלקוח הדפיס `Checked 20,000,000 numbers in 9.4 s (2,133,333 numbers/s)`.
- חסמנו משתמש באמצע ריצה: הלקוח הדפיס BLOCKED ויצא עם קוד 0, ולא נשאר אף Process.
- בדיקות חלק ב עם הלקוח האמיתי (`part_a`,‏ `found`,‏ `client_wait`,‏ `killed` ו־`three`) עברו שוב.

## שלב C7: ממשק הניהול

**מה נבנה:**
- **`admin_web.py`:** אפליקציית Flask שרצה כתהליך נפרד: `python admin_web.py`, על `admin_port` מקובץ ההגדרות.
  - `admin_required`: כל דף בודק במסד שה־`user_id` שבעוגייה הוא באמת `is_admin = 1`.
  - כניסה: `UserManager.admin_id`, אותה בדיקת סיסמה כמו בפרוטוקול. משתמש רגיל, סיסמה שגויה או `' OR 1=1 --` נדחים.
  - **Flask כותב רק לטבלת `commands`, גם בזמן כניסה.** לכן ‏`last_login_at` לא מתעדכן כשמנהל נכנס לממשק.
  - כל בקשה פותחת חיבור משלה למסד (`with db.session()`) וסוגרת אותו. Flask לא קורא ל־`init_db`, כי גם יצירת טבלאות היא כתיבה: השרת יוצר אותן.
  - המפתח הסודי של Flask: ממשתנה הסביבה `ADMIN_SECRET_KEY`, ואם הוא לא מוגדר, מספר אקראי בכל הפעלה (`secrets.token_hex`).
  - כל פעולה היא POST עם `csrf`: מספר אקראי שנשמר בעוגייה ונשלח בטופס. זה מונע מאתר אחר ללחוץ בשם המנהל.
- **דפים (בתיקייה `templates/`):** משתמשים (בלי מלח ובלי password_hash), חיבורים (פעילים, ועוד 50 שנסגרו לאחרונה, עם client_name), משימות עם סינון לפי סטטוס (200 הראשונות לפי הטווח), ופקודות עם סטטוס ותוצאה. בראש כל דף: אחוז הטווח שנבדק וכמה משימות יש בכל סטטוס.
- **כפתורים:** חסימה ושחרור בדף המשתמשים ובדף החיבורים, וטופס לשינוי גודל משימה. כל אחד מהם מכניס שורה אחת ל־`commands`. ‏Flask מסרב לחסום מנהל, לגודל שאינו חיובי, למשתמש שלא קיים ולפקודה לא מוכרת.
- **`server.py`, ‏`command_loop`:** ‏Thread שבודק פעם בשנייה (`COMMAND_SECONDS`) אם יש פקודות PENDING. הוא מבצע כל פקודה ומעדכן אותה ל־DONE או FAILED, עם `done_at` ו־`result`.
  - `block_user`: קובע `is_blocked = 1` (אבל אם זה מנהל, הפקודה נכשלת: "an admin cannot be blocked"). לכל חיבור פעיל של המשתמש: משחרר את המשימה שלו לתור, שולח `ERROR BLOCKED` מחוץ ל־Lock, וסוגר את החיבור. ה־`finally` של ה־Thread של הלקוח סוגר את השורה ב־sessions. התוצאה נראית כך: `closed 1 session(s), released 1 job(s)`. בנוסף, ‏`assign` בודק `is_blocked` בתוך אותה טרנזקציה, למקרה שבקשה הגיעה בדיוק ברגע החסימה.
  - `UNBLOCK_USER`: ‏`is_blocked = 0`.
  - `JobManager.set_chunk_size`: בטרנזקציית `BEGIN IMMEDIATE` אחת. קוראים את כל ה־WAITING, מאחדים טווחים צמודים (כל רצף של WAITING בין משימות ASSIGNED או DONE הוא "run"), מוחקים את ה־WAITING, ומכניסים את אותם טווחים מחולקים לפי הגודל החדש. משימות ASSIGNED ו־DONE לא משתנות. בסוף בודקים שאין חור ואין חפיפה מ־`search_start` עד `search_end`. אם יש בעיה, נזרקת חריגה והכול מתבטל. גודל שאינו חיובי, או גודל שייצור יותר מ־100,000 משימות (`MAX_NEW_JOBS`), נדחים, כדי ש־job_id יישאר בן 6 ספרות.
  - שימו לב: משימות שנוצרות מחדש מתחילות עם `attempts = 0`. בתרחיש ההדגמה משנים את chunk_size לפני החסימה, ולכן שם רואים `attempts = 1`.
- `requirements.txt`: ‏Flask ו־SQLAlchemy. הותקנו ב־`.venv`.

**בדיקות:**
- `admin_web` (‏Flask test client על מסד זמני):
  - בלי כניסה: הפניה ל־login. משתמש רגיל, סיסמה שגויה והזרקת SQL קיבלו 401. מנהל נכנס.
  - כל הדפים החזירו 200, ובדף המשתמשים אין מלח ואין גיבוב.
  - POST בלי csrf קיבל 400, ו־GET ל־`/command` קיבל 405.
  - מתוך 7 בקשות, רק 3 הפקודות התקינות נכנסו. חסימת מנהל, גודל 0, משתמש 999 ו־DROP_ALL לא נכנסו.
  - **Flask כותב רק ל־commands:** השווינו את הטבלאות users,‏ sessions ו־jobs לפני ואחרי, וגם רשמנו כל פקודת כתיבה ש־Flask שלח ל־SQLite (`set_trace_callback`). כל הכתיבות היו `INSERT INTO commands`, כולל בזמן הכניסה.
- `server_commands` (שרת אמיתי):
  - BLOCK_USER: הלקוח קיבל BLOCKED והחיבור נסגר. התוצאה: `closed 1 session(s), released 1 job(s)`.
  - חסימת מנהל: FAILED, ‏"an admin cannot be blocked".
  - ‏UNBLOCK: ‏DONE.
  - ‏SET_CHUNK_SIZE: הגודל 0 נכשל. הגודל 1 נכשל (היה יוצר 900,000 משימות). הגודל 30,000 הפך 9 משימות WAITING בשני runs ל־31 משימות, וה־DONE שבאמצע לא השתנה. שתי שאילתות הבדיקה החזירו 0 שורות.
- `admin_web.py` רץ כתהליך נפרד, ו־GET `/login` עבד.

## שלב C8: בדיקה סופית

מריצים: `python test_protocol.py`, ואז `cd tests`, ‏`python part_b_checks.py` ו־`python part_c_checks.py`.
בריצה האחרונה: ‏20 מתוך 20 בדיקות של המורה, ‏17 מתוך 17 בחלק ב ו־35 מתוך 35 בחלק ג. אחרי כל ריצה לא נשאר אף Process.

| ניסוי מ־ג8 ומהצ׳קליסט | בדיקה | תוצאה |
|---|---|---|
| ‏test_protocol.py | `teacher` | ‏Ran 20 tests, OK |
| חמישה Threads נרשמים עם אותו שם | `five` | ‏1 REGISTERED ו־4 USERNAME_TAKEN |
| אותה סיסמה נותנת גיבוב שונה, ואין סודות קריאים במסד | `secrets` | מלח ו־password_hash שונים. השם והסיסמה לא בקבצי המסד ולא בלוג |
| שלושה לקוחות ויותר עד הסוף, אחד נהרג ואחד שותק | `many_clients` | ‏40 מתוך 40 DONE. המשימות של הנהרג ושל השותק הגיעו ל־`attempts = 1` ולקוח אחר סיים אותן. אין חור ואין כפילות |
| השרת עולה מחדש אחרי שלוש משימות | `restart` | ממשיך ב־job-000004. המשימה המוחזקת חזרה ל־WAITING עם attempts=1, והחיבורים נסגרו |
| לקוח אחד מוצא, כולם עוצרים | `found_db`, `found` | שורת FOUND במסד, ‏STOP אצל 3 מתוך 3, אין Processes שנשארו, ‏REQUEST_WORK מאוחר מקבל STOP |
| חסימת אחד מארבעה, ניסיון התחברות, שחרור | `demo` (שלבים 7–10) | ‏`closed 1 session(s), released 1 job(s)`. הלקוח הדפיס BLOCKED, ‏LOGIN שוב נתן BLOCKED בלי שורה חדשה, ואחרי השחרור הוא קיבל session חדש ומשימות |
| שינוי chunk_size בזמן ריצה | `demo` (שלבים 5–6), `server_commands` | ‏16 משימות WAITING הפכו ל־640, ומשימות DONE התווספו. אין חורים |
| ‏`' OR 1=1 --` | `injection`, `register`, `admin_web` | נשמר כטקסט רגיל: כשם משתמש מקבל INVALID_USERNAME או BAD_LOGIN, וכסיסמה הוא עובד רק כשמקלידים אותו בדיוק |
| שתי השאילתות מפרק 9 בצ׳קליסט | `many_clients`, `server_commands`, `demo` | ‏0 שורות בכל פעם, גם אחרי שינוי chunk_size |
| תרחיש ההדגמה המלא (פרק 8) | `demo` | ‏8 מתוך 8 שלבים |

**חיפוש בקוד לפי כללי חלק ג:**
- אין `recv`,‏ `sendall`,‏ `json.dumps` או `json.loads` מחוץ ל־`protocol.py`. ‏`json.load` מופיע רק ב־`common/config.py`.
- אין חתימה, טווח, פורט, כתובת, קובץ מסד, chunk_size או lease כתובים בקוד.
- אין הדפסה של שם משתמש או סיסמה: ‏`describe` מציג `***`.
- אין SQL שנבנה ממחרוזות. כל השאילתות עוברות דרך SQLAlchemy עם פרמטרים, והשאילתות הקבועות היחידות הן ה־PRAGMA וה־BEGIN.
- ניתוח `ast` של כל בלוק `with`: אף Lock ואף טרנזקציה לא מחזיקים פעולת רשת. היוצא מן הכלל היחיד הוא `_send_lock` ב־`protocol.py`, שכל תפקידו הוא להגן על `sendall`.

**תקלות אמיתיות שמצאנו בשלב הזה:**
1. **Processes יתומים (תקלה בקוד):** אחרי הריצה המלאה נשארו 35 Processes עובדים, שאבא שלהם כבר מת. כך מצאנו: ‏`pool_workers` מצא אותם, ו־`Get-CimInstance` הראה שה־ParentProcessId שלהם לא קיים. הסיבה: כשהורגים לקוח בכוח (למשל End task במנהל המשימות), העובדים ב־Windows לא מרגישים בזה. הם מחכים לעבודה מצינור (pipe) שלא נשבר, כי שאר העובדים עדיין מחזיקים אותו פתוח. בגלל זה גם שתי בדיקות נכשלו (`found_db` ו־`client_class`): הן ספרו את היתומים. הפתרון: ‏`exit_with_parent` ב־`client.py`. כל עובד מפעיל Thread שמחכה ל־`multiprocessing.parent_process()`, ויוצא כשהאבא מת. אחרי התיקון הרגנו רק את התהליך הראשי של לקוח, וכל 20 העובדים נעלמו.
2. **בדיקת `many_clients` לא יציבה:** עם משימות של 100,000 מספרים, משימה לוקחת שבריר שנייה, ולכן לפעמים הלקוח נהרג בין משימות, כשלא היה בידיו כלום לשחרר. הפתרון בבדיקה: משימות של 5 מיליון מספרים, ולהרוג את הלקוח רק אחרי שרואים במסד שיש לו משימה ASSIGNED.
3. **בדיקת ההדגמה, שלב 7:** הבדיקה רשמה איזו משימה מחזיק client_C, אבל עד שהחסימה הגיעה הוא כבר סיים אותה ולקח אחרת (המשימות קצרות אחרי שינוי chunk_size). הפתרון: המשימה ששוחררה היא המשימה היחידה ש־`attempts` שלה עלה ל־1.

**שינוי קטן בלקוח:** בתרחיש ההדגמה צריך ארבעה לקוחות עם שמות תצוגה שונים (client_A עד client_D), ולכן הלקוח שואל עכשיו גם "Display name" (ו־Enter נותן `md5_client`).

**פרצות ידועות (לתיק הפרויקט):** הסיסמה עוברת ברשת כטקסט גלוי עד שלב ההצפנה. MD5 מהיר מדי לסיסמאות חלשות. ממשק הניהול ב־HTTP רגיל.
