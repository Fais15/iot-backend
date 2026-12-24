\documentclass[conference]{IEEEtran}
\usepackage[utf8]{inputenc}
\usepackage[T1]{fontenc}
\usepackage[english]{babel}
\usepackage{booktabs,array,amsmath,amssymb,tikz,float,capt-of,graphicx,listings,enumitem}
\usetikzlibrary{positioning,arrows.meta,shapes.misc,fit,calc}
\usepackage[hidelinks]{hyperref}
\graphicspath{{gbr/}}
\setlist{nosep,leftmargin=*,topsep=2pt}

% ---------- macros ----------
\urlstyle{tt}
\newcommand{\kode}[1]{\path{#1}}
\newcommand{\hashblok}[4]{\begin{tabular}[t]{@{}l@{}}\texttt{#1}\\\texttt{#2}\\\texttt{#3}\\\texttt{#4}\end{tabular}}
\newcolumntype{L}[1]{>{\raggedright\arraybackslash}p{#1}}
\lstset{basicstyle=\ttfamily\scriptsize,breaklines=true,frame=single,columns=fullflexible,
  keepspaces=true,showstringspaces=false,xleftmargin=2pt,xrightmargin=2pt,aboveskip=4pt,belowskip=2pt}

\begin{document}

\title{A Validated MQTT Ingestion, Over-the-Air Update, Dashboard and Automatic-Reporting Platform for an ESP32-S3 (Class 5C): Interim Report and Integration with Class 5A}

\author{\IEEEauthorblockN{Class 5C Group \textit{[Muhammad Azhar Reza Faishal - 2042211109. Annisaa Zulfa Ahsanah - 2042241040]}}
\IEEEauthorblockA{Collaborative IoT Assignment, Classes 5A and 5C\\
\textbf{Interim report (extended edition)}, December 2026}}

\maketitle

\begin{abstract}
This report documents the cloud-side platform built by Class 5C for a collaborative IoT assignment in which Class 5A develops an ESP32-S3 device that classifies gas-sensor data. The platform receives telemetry over MQTT with schema-based validation, stores rejected payloads with machine-readable reasons (a dead-letter collection), removes duplicates with a database-level uniqueness constraint, filters traffic by tenant, checks classifier labels against the model's class list, and counts accepted, rejected and duplicate messages per device and hour. It also serves a firmware over-the-air (OTA) update service (registry, manifest, rate-limited chunk delivery, status monitoring, rollback-aware result handling), a web dashboard (device status, firmware version, inference time series, OTA progress, ingestion health, alarms), and an automatic reporting pipeline (query, aggregation, statistics, gnuplot, LaTeX) in which every number printed in the PDF is traceable to a hashed \texttt{stat.json}. The deployment uses Azure Cosmos DB for MongoDB, which forced two design adaptations (index-backed sorting and 512~KB firmware pieces). Class 5A's model (12 classes, 432 features) was exercised against the platform by a simulated device of ours that runs 5A's own model code on dataset D1, and 5A's own publishing program (\texttt{kelas-a-sim}, flagged synthetic) already delivers 58 inferences over 12 classes to the deployed system, as shown on the live dashboard. Automated tests pass in full (9 backend unit tests, 16 protocol-library unit tests, a 51-check platform suite, a 14-check suite with 5A's model, statistics cross-checked against \texttt{scipy}), and team-run tests on Azure behaved as expected. \textbf{No test with physical ESP32-S3 hardware has been performed}: 5A's networking, telemetry and OTA firmware modules were still empty in the latest archive we received, and six OTA campaigns to one test device ended without a reply. This report therefore contains no hardware performance figures, and it lists explicitly what has and has not been verified.
\end{abstract}

\begin{IEEEkeywords}
IoT, MQTT, OTA update, schema validation, idempotent ingestion, dead-letter queue, Azure Cosmos DB, Rust, ESP32-S3, reproducible reporting
\end{IEEEkeywords}

%=====================================================================
\section{Introduction}
\subsection{Context and Scope}
The assignment \cite{panduan} pairs two classes. Class 5A builds the sensing and inference device (an ESP32-S3 running a quantized classifier written in Rust). Class 5C builds the cloud platform that the device talks to: it must ingest data reliably, show system state, push firmware updates safely, and produce a report whose numbers can be traced to stored data. The two sides meet at a data contract (an MQTT topic scheme with JSON payloads, plus an OTA protocol) that both classes must freeze before integration.

This report covers the 5C side and the integration work with 5A up to the date of writing. It is deliberately explicit about verification status: statements about behaviour are tied either to automated tests we ran, to tests the group ran against the deployed Azure system, or to screenshots of the live dashboard; anything else is marked as not verified.

\subsection{Contributions}
\begin{itemize}
\item A schema-driven, idempotent MQTT ingestion service with a dead-letter store, per-device hourly counters, tenant filtering, label consistency checks, and explicit handling of untrusted device clocks (Section~\ref{sec:ingest}).
\item An OTA service whose result handling is aware of rollback (a rollback is never recorded as a successful update), with a device-side protocol library that assembles chunks idempotently (Sections~\ref{sec:ota} and~\ref{sec:5a}).
\item Adaptations required by Azure Cosmos DB for MongoDB (Section~\ref{sec:cosmos}).
\item A dashboard covering device status, firmware version taken from telemetry, inference series, OTA progress, ingestion health and alarms (Section~\ref{sec:dash}).
\item A one-command reporting pipeline with reproducible statistics, formal tests with effect sizes, and hardening against template injection (Section~\ref{sec:report}).
\item An integration package for 5A: a frozen-contract document with real message examples, a \texttt{no\_std} protocol crate, and a simulated device that runs 5A's own model (Section~\ref{sec:5a}).
\item An inventory of what was tested, defects found by testing, and what remains unverified (Sections~\ref{sec:verif} and~\ref{sec:limits}).
\end{itemize}

%=====================================================================
\section{System Overview and Configuration}
\subsection{Architecture}
Figure~\ref{fig:arch} shows the architecture. Devices and the backend never talk directly; all traffic goes through an MQTT broker. The backend (Rust, \texttt{actix-web}) subscribes to telemetry, events, state and OTA status/acknowledgements for the group's tenant only, and publishes OTA manifests and chunks. The dashboard (static site on Netlify) and the report generator read through the backend's HTTP API.

\begin{figure*}[t]
\centering
\resizebox{\textwidth}{!}{%
\begin{tikzpicture}[
  node distance=9mm and 11mm,
  box/.style={draw, rounded corners=2pt, minimum height=9mm, minimum width=24mm, align=center, font=\small},
  arr/.style={-{Stealth[length=2mm]}, thick},
  lbl/.style={font=\scriptsize, align=center}]
\node[box] (dev) {Class 5A device\\(ESP32-S3 / simulated)};
\node[box, right=of dev] (brk) {MQTT\\broker};
\node[box, right=of brk, minimum width=30mm] (be) {Rust backend (actix-web)\\ \scriptsize modules \texttt{ingest}, \texttt{ota}};
\node[box, right=14mm of be] (db) {Azure\\Cosmos DB};
\node[box, below=of be] (ui) {Dashboard\\(Netlify)};
\node[box, right=of ui] (lap) {Report generator\\(Python, gnuplot, LaTeX)};
\draw[arr] ([yshift=2mm]dev.east) -- node[lbl, above]{telemetry,\\status, ack} ([yshift=2mm]brk.west);
\draw[arr] ([yshift=-2mm]brk.west) -- node[lbl, below]{offer,\\chunk} ([yshift=-2mm]dev.east);
\draw[arr] ([yshift=2mm]brk.east) -- node[lbl, above]{subscribe} ([yshift=2mm]be.west);
\draw[arr] ([yshift=-2mm]be.west) -- node[lbl, below]{publish} ([yshift=-2mm]brk.east);
\draw[arr] (be) -- node[lbl, above]{store/read} (db);
\draw[arr] (ui) -- node[lbl, left]{HTTP} (be);
\draw[arr] (lap.north) -- node[lbl, right, pos=0.4]{HTTP} ([xshift=9mm]be.south);
\end{tikzpicture}}
\caption{System architecture. Telemetry and OTA traffic share one broker using the topic pattern \texttt{iot5/\{tenant\}/\{device\_id\}/...}.}
\label{fig:arch}
\end{figure*}

\subsection{Software Stack}
Table~\ref{tab:sw} lists the stack. Library versions are taken from \texttt{Cargo.lock}; the Rust toolchain version is the one used for compile checks and automated tests in the development environment.

\begin{table}[t]
\caption{Software stack of the platform.}
\label{tab:sw}
\centering\small
\begin{tabular}{@{}l L{4.2cm}@{}}
\toprule
Component & Version / note \\
\midrule
Backend language & Rust (compile and tests with 1.91.1) \\
Web framework & actix-web 4.15.0 \\
MQTT client & rumqttc 0.24.0 \\
Database driver & mongodb 2.8.2 \\
Database & Azure Cosmos DB for MongoDB \\
Hashing, encoding & sha2 0.10.9, base64 0.22.1, hex 0.4.3 \\
Backend / dashboard hosting & Azure Container Apps / Netlify \\
Reporting & Python 3 (standard library only), gnuplot 6.0, pdfTeX \\
Device-side logic library & \texttt{protokol5c} (Rust, \texttt{no\_std}+\texttt{alloc}) \\
\bottomrule
\end{tabular}
\end{table}

\subsection{Runtime Configuration}
All behaviour that depends on the deployment is configured through environment variables (Table~\ref{tab:env}); secrets are never part of the repository (the \texttt{.env} file is excluded from both Git and the Docker image).

\begin{table*}[t]
\caption{Environment variables read by the backend.}
\label{tab:env}
\centering\small
\begin{tabular}{@{}L{3.7cm} L{3.7cm} L{8.3cm}@{}}
\toprule
Variable & Default & Purpose \\
\midrule
\kode{MONGODB_URI} & required & Database connection string (secret) \\
\kode{MONGODB_DB}, \kode{MONGODB_COLLECTION} & \texttt{iotdb}, \texttt{sensordata} & Database name; legacy sensor collection \\
\kode{MQTT_HOST}, \kode{MQTT_PORT} & \texttt{broker.hivemq.com}, 1883 & Broker address \\
\kode{MQTT_USER}, \kode{MQTT_PASSWORD} & none & Optional credentials; empty values are treated as unset \\
\kode{MQTT_CLIENT_ID} & \texttt{rust\_backend\_client} & Must differ between concurrently running backends, or the broker disconnects one of them \\
\kode{MQTT_PREFER_IPV4} & false & Resolve the broker to IPv4 (needed behind VPNs without IPv6) \\
\kode{MQTT_TENANT} & none (all tenants) & Restrict subscriptions to \texttt{iot5/\{tenant\}/+/...} \\
\kode{INGEST_LABELS} & none (check off) & Comma-separated class list in score order \\
\kode{INGEST_MAX_BYTES} & 4096 & Maximum payload size \\
\kode{DEVICE_LOST_SECONDS} & 90 & Silence after which a device is shown as lost \\
\kode{ALARM_AKTIF_MENIT} & 10 & Window for ``active'' warning/critical alarms (minutes) \\
\kode{OTA_ADMIN_TOKEN} & none (writes refused) & Token for upload, campaign creation and download; at least 12 characters \\
\kode{OTA_CHUNK_INTERVAL_MS} & 50 & Delay between chunks (clamped to 5--2000 ms) \\
\kode{OTA_OFFER_WAIT_S} & 60 & Wait for the device to report \texttt{DOWNLOADING} (2--600 s) \\
\kode{OTA_STALL_SECONDS} & 120 & Silence after which an unfinished OTA is flagged as stalled \\
\kode{ALLOWED_ORIGIN} & none (any origin) & Restricts CORS to the dashboard origin \\
\bottomrule
\end{tabular}
\end{table*}

\subsection{Topic Plan}
Table~\ref{tab:topics} summarizes the topics. Topics follow \kode{iot5/{tenant}/{device_id}/{category}/{sub}}; \texttt{tenant} and \texttt{device\_id} must match \texttt{[a-z0-9-]\{1,40\}}. When \texttt{MQTT\_TENANT} is set, the backend subscribes only to that tenant and additionally drops any message whose topic carries a different tenant. This matters on a shared public broker: during development the backend received (and stored) other groups' retained state messages until the filter was introduced.

\begin{table}[t]
\caption{MQTT topics handled by the backend (below \texttt{iot5/t/d/}).}
\label{tab:topics}
\centering\small
\begin{tabular}{@{}L{3.0cm} L{1.6cm} L{1.2cm} L{1.6cm}@{}}
\toprule
Topic & Direction & QoS & Module \\
\midrule
\kode{telemetry/inference} & in & 1 & \texttt{ingest} \\
\kode{telemetry/raw} & in & 0--1 & \texttt{ingest} \\
\kode{telemetry/health} & in & 1 & \texttt{ingest} \\
\kode{event/alarm} & in & 1 & \texttt{ingest} \\
\kode{state/online} & in & 1, retained & \texttt{ingest} \\
\kode{ota/status}, \kode{ota/ack} & in & 1 & \texttt{ota} \\
\kode{ota/offer}, \kode{ota/chunk} & out & 1 & \texttt{ota} \\
\bottomrule
\end{tabular}
\end{table}

Subscriptions are (re-)installed on every connection acknowledgement, not once at start-up; an earlier version of the legacy code subscribed once before its event loop and could silently lose subscriptions after a reconnect.

%=====================================================================
\section{Data Contract and Ingestion}\label{sec:ingest}
\subsection{Payload Contract}
Every telemetry, event and state payload carries nine common fields (Table~\ref{tab:common}); each topic adds its own required fields (Table~\ref{tab:fields}). A frozen contract document with real example messages is part of the integration package (Section~\ref{sec:5a}).

\begin{table}[t]
\caption{Common fields (all JSON telemetry/event/state payloads).}
\label{tab:common}
\centering\small
\begin{tabular}{@{}l L{5.2cm}@{}}
\toprule
Field & Meaning \\
\midrule
\kode{schema_version} & Must equal \texttt{"1.0"} \\
\kode{device_id} & Must equal the \texttt{device\_id} in the topic \\
\kode{msg\_id} & Unique per device, also across restarts \\
\texttt{ts}, \kode{ts_sync} & RFC~3339 UTC timestamp \cite{rfc3339}; whether the device clock is synchronized \\
\kode{uptime_ms} & Milliseconds since boot (integer) \\
\kode{fw_version} & Running firmware version string \\
\texttt{mode} & \texttt{live} or \texttt{replay} \\
\texttt{synthetic} & \texttt{true} for simulated or generated data \\
\bottomrule
\end{tabular}
\end{table}

\begin{table}[t]
\caption{Additional required fields per topic.}
\label{tab:fields}
\centering\small
\begin{tabular}{@{}L{1.6cm} L{5.7cm}@{}}
\toprule
Topic & Required fields \\
\midrule
inference & \kode{model_id}, \texttt{tugas} (\texttt{klasifikasi}), \texttt{label}, \kode{label_idx}, \texttt{skor} (array), \kode{latensi_inferensi_us}; optional \kode{model_sha256}, \kode{sumber_cuplikan}, \kode{label_benar}, \kode{rekaman_id} \\
raw & \texttt{kanal} (names), \kode{nilai_adc} (integers, same length) \\
health & \kode{heap_bebas_byte}, \kode{rssi_dbm}, \kode{reconnect_count}, \kode{publish_gagal_count}, \kode{reset_reason}, \kode{slot_aktif} \\
alarm & \texttt{jenis}, \texttt{tingkat} (\texttt{info}/\texttt{peringatan}/\texttt{kritis}), \texttt{pesan} \\
state & \texttt{status} (\texttt{online}/\texttt{offline}), \texttt{alasan} (\texttt{boot}/\texttt{will}/\texttt{shutdown}) \\
\bottomrule
\end{tabular}
\end{table}

The optional fields \kode{label_benar} (ground-truth label) and \kode{rekaman_id} (record identifier) are a 5C proposal: when replaying a dataset, the device can include them so that the platform computes accuracy and a confusion matrix by itself. They are stored when present and ignored otherwise. Fields outside the schema are not stored; only their names are recorded.

\subsection{Declarative Schema}
Required fields and types for each topic are declared once, as a table in the source (\texttt{ingest.rs}); the validator iterates that table, and the JSON Schema served at \kode{/ingest/skema} is derived from the same table. This removes a classic failure mode in which documentation and behaviour drift apart.

\subsection{Validation Algorithm}
Validation is a pure function (no database access), which makes it directly unit-testable. Figure~\ref{fig:flow} shows the order of checks; Table~\ref{tab:reasons} lists the reason code recorded for each rejection.

\begin{figure*}[t]
\centering
\resizebox{\textwidth}{!}{%
\begin{tikzpicture}[node distance=4mm,
  blk/.style={draw, rounded corners=2pt, align=center, font=\scriptsize, minimum height=9mm, minimum width=21mm},
  rej/.style={draw, dashed, rounded corners=2pt, align=center, font=\scriptsize, fill=black!6, minimum height=8mm, minimum width=105mm},
  arr/.style={-{Stealth[length=1.8mm]}}]
\node[blk] (a) {MQTT\\message};
\node[blk, right=of a] (b) {size $\le$\\4096 B?};
\node[blk, right=of b] (c) {valid JSON\\object?};
\node[blk, right=of c] (d) {\texttt{schema\_version}\\= 1.0?};
\node[blk, right=of d] (e) {required fields\\and types};
\node[blk, right=of e] (f) {\texttt{device\_id}\\= topic?};
\node[blk, right=of f] (g) {cross-field\\rules};
\node[blk, right=of g, minimum width=30mm] (h) {range/label flags,\\effective time,\\insert (unique key)};
\node[rej, below=10mm of $(b)!0.5!(g)$] (dl) {reject: store raw payload in dead-letter collection with reason; increment counters};
\draw[arr] (a)--(b); \draw[arr] (b)--(c); \draw[arr] (c)--(d); \draw[arr] (d)--(e); \draw[arr] (e)--(f); \draw[arr] (f)--(g); \draw[arr] (g)--(h);
\foreach \n in {b,c,d,e,f,g} \draw[arr, dashed] (\n.south) -- (\n |- dl.north);
\end{tikzpicture}}
\caption{Ingestion validation order. A failed check at any stage sends the payload to the dead-letter collection; a duplicate key at the final insert is counted as a duplicate, not as a rejection.}
\label{fig:flow}
\end{figure*}

\begin{table*}[t]
\caption{Validation rules (V-numbers follow the assignment's Appendix A) and the reason recorded in the dead-letter collection.}
\label{tab:reasons}
\centering\small
\begin{tabular}{@{}l L{3.4cm} L{5.8cm} L{4.8cm}@{}}
\toprule
Rule & Reason code & Trigger & Notes \\
\midrule
V6 & \kode{terlalu_besar} & Payload longer than \kode{INGEST_MAX_BYTES} & Checked before parsing; nothing is partially processed \\
V1 & \kode{json_tidak_sah} & Not valid JSON (or \kode{tipe_salah} if not an object) & Parser message kept as detail \\
V2 & \kode{versi_tidak_dikenal} & \kode{schema_version} not \texttt{"1.0"} & Received value kept as detail \\
V3 & \kode{medan_hilang} & Required field missing or \texttt{null} & Field name kept as detail \\
V4 & \kode{tipe_salah} & Wrong type, enum value or timestamp format; \texttt{kanal} and \kode{nilai_adc} lengths differ & Includes classification-specific requirements (label, index, scores) \\
V5 & \kode{id_tidak_cocok} & Payload \texttt{device\_id} differs from topic & Prevents a device from writing as another \\
V7 & (duplicate) & \texttt{(device\_id, msg\_id)} already stored & Dropped by the unique index; counted as duplicate \\
V8 & (flag) & Numeric value outside agreed range & \textbf{Stored} and flagged; ranges provisional \\
--- & (flag) & Unknown label, index inconsistent with class order, \texttt{skor} length $\neq$ number of labels, unknown ground-truth label & \textbf{Stored} and flagged; list from \kode{INGEST_LABELS} \\
--- & \kode{topik_tidak_dikenal}, \kode{gagal_simpan} & Unknown topic pattern; database refused the write & Added by 5C \\
\bottomrule
\end{tabular}
\end{table*}

The provisional V8 ranges are: \texttt{uptime\_ms} $\in[0,10^{13}]$, \kode{latensi_inferensi_us} $\in[0,6\times10^{7}]$, \kode{rssi_dbm} $\in[-127,0]$, \kode{heap_bebas_byte} $\in[0,10^{9}]$, and every classifier score $\in[0,1]$. Out-of-range data are stored but flagged (\kode{di_luar_rentang}, with the offending field names), because rejecting a physically odd but real measurement would silently remove evidence; the flag lets reports exclude or inspect it.

\subsection{Dead-Letter Store}
A rejected payload is never discarded. The dead-letter collection keeps the full payload (up to 64~KB of text), its size, the topic, the reason code, a detail string, the expected schema version and the receive time. The device identifier used for the counters is taken from the topic, so even payloads that lie about their \texttt{device\_id} are attributed to the topic's device. The dashboard shows the ten most recent rejections, and CSV exports are available for evidence.

\subsection{Idempotence and Deduplication}
MQTT QoS~1 guarantees at-least-once delivery, so duplicates are normal. Deduplication is not done by application code (which would depend on execution order) but by a \emph{unique index} on \texttt{(device\_id, msg\_id)} in each telemetry collection: the second insert fails with a duplicate-key error, which the service classifies as a duplicate. Two practical consequences were observed: (i) retained state messages are redelivered by the broker every time the backend reconnects, so they appear as duplicates after each restart; (ii) the device's will message reuses one \texttt{msg\_id} per connection, so at most one will per boot is recorded (the dashboard still degrades such a device to ``lost'' by silence).

\subsection{Time Handling}
Device clocks are untrusted. The \emph{effective time} of a message is the device timestamp only if \kode{ts_sync} is true; otherwise it is the server receive time. If \kode{ts_sync} is true but the device timestamp differs from the receive time by more than 24~h, the row is flagged \kode{ts_menyimpang} (kept, but excluded from end-to-end latency statistics). The receive time is stored for every row.

\subsection{Counters}
For every device and every UTC hour the service keeps five counters: arrived, accepted, rejected (also broken down per reason as \texttt{tolak\_}$\langle$reason$\rangle$), duplicate and out-of-range. Arrived equals accepted plus rejected plus duplicate; this identity was checked in the test suite (for example, a 7-message test yields 7 = 1 + 5 + 1).

\subsection{Storage Model}
Table~\ref{tab:coll} lists the collections. A small per-device document (\kode{device_terakhir}) is updated on every accepted message, holding last-seen time, firmware version, mode, synthetic flag, latest state and reason, active slot, RSSI, free heap, and the time of the last inference; the dashboard's device table reads only this collection and the counters, with no sorting or scanning of telemetry.

\begin{table}[t]
\caption{Collections and their unique indexes.}
\label{tab:coll}
\centering\small
\begin{tabular}{@{}L{3.9cm} L{3.4cm}@{}}
\toprule
Collection & Unique index \\
\midrule
\kode{telemetry_inference}, \kode{telemetry_raw}, \kode{telemetry_health}, \kode{event_alarm}, \kode{state_events} & \texttt{(device\_id, msg\_id)} \\
\kode{device_terakhir} & \texttt{device\_id} \\
\kode{penghitung} (counters) & \texttt{(device\_id, jam)} \\
\kode{surat_mati} (dead letters) & --- \\
\kode{firmware} (registry) & \texttt{id}; \texttt{version\_code} \\
\kode{firmware_chunks} & \texttt{(id, idx)} \\
\kode{ota_campaigns} & \texttt{(campaign\_id, device\_id)} \\
\kode{ota_events} & \texttt{(device\_id, msg\_id)} \\
\kode{sensordata}, \kode{firmware_blobs} & legacy \\
\bottomrule
\end{tabular}
\end{table}

%=====================================================================
\section{OTA Update Service}\label{sec:ota}
\subsection{Firmware Registry}
Uploads (multipart, at most 8~MB) record a version string (letters, digits and \texttt{.\_-+}, at most 32 characters), a mandatory integer \emph{version code} that must be unique, a description, and the SHA-256 of the file. Version codes give the device a monotonic quantity to compare; the string is only for humans. Versions ending in \texttt{-failtest} are flagged and cannot be sent to a device unless the campaign explicitly allows it, so that a deliberately broken image used for rollback tests is not delivered by accident.

Files are stored in 512~KB pieces (Section~\ref{sec:cosmos}). When a campaign is created the service re-assembles the stored file and compares its SHA-256 with the registry; a mismatch cancels the campaign before any message is sent.

\subsection{Manifest and Chunks}
The manifest sent to \texttt{ota/offer} contains, for one device: campaign id, firmware version and code, SHA-256, size in bytes, chunk size (256--4096 bytes, default 1024), chunk count, encoding (\texttt{base64}), minimum required running version code, a downgrade flag, and the download and self-test deadlines. Each chunk on \texttt{ota/chunk} carries the campaign id, sequence number, total, Base64 data and the SHA-256 of that chunk's raw bytes. Complete examples are in Appendix~\ref{app:examples}.

\subsection{Campaign Orchestration}
For every target device the backend runs the following sequence independently:
\begin{enumerate}
\item Publish the manifest (QoS~1) and mark the device \texttt{OFFER\_DIKIRIM} (offer sent).
\item Wait up to \kode{OTA_OFFER_WAIT_S} for the device to report \texttt{DOWNLOADING}. If the device reports a terminal state (for example \texttt{FAILED}), stop. If nothing arrives, record \texttt{OFFER\_TIMEOUT}.
\item Publish chunks in order with a fixed delay between chunks (default 50~ms, roughly 20 chunks per second); every 20 chunks update the progress counter and stop if the device has reached a terminal state.
\item Record the server-side progress (\texttt{chunk\_terkirim}) and wait for the device's own status messages; device acknowledgements are stored as a set of sequence numbers, so repeated acknowledgements are harmless.
\end{enumerate}
The service does not retransmit lost chunks (it relies on QoS~1), and it does not batch acknowledgements; both are listed as future work.

\subsection{Device-Side Protocol}
The device implements the ten-state machine of Figure~\ref{fig:state}. On receiving a manifest it reports \texttt{OFFERED}, validates it (Table~\ref{tab:manifest}), then reports \texttt{DOWNLOADING} and acknowledges each chunk. A status message is sent on every transition, and optionally every 25 chunks during the download so that the dashboard can show progress.

\begin{figure}[t]
\centering
\begin{tikzpicture}[
  node distance=3.2mm,
  st/.style={draw, rounded corners=1.5pt, font=\scriptsize\ttfamily, minimum height=5mm, minimum width=22mm, align=center},
  ok/.style={st, fill=black!8},
  bad/.style={st, dashed},
  arr/.style={-{Stealth[length=1.6mm]}}]
\node[st] (a) {IDLE};
\node[st, below=of a] (b) {OFFERED};
\node[st, below=of b] (c) {DOWNLOADING};
\node[st, below=of c] (d) {VERIFYING};
\node[st, right=14mm of a] (e) {READY\_TO\_BOOT};
\node[st, below=of e] (f) {REBOOTING};
\node[st, below=of f] (g) {SELF\_TEST};
\node[ok, below=of g] (h) {CONFIRMED};
\node[bad, below=of d] (x) {FAILED};
\node[bad, below=of h] (y) {ROLLED\_BACK};
\draw[arr] (a)--(b); \draw[arr] (b)--(c); \draw[arr] (c)--(d);
\draw[arr] (d.east) -| ([xshift=-3mm]e.south west) -- ([xshift=-3mm]e.west) -- (e.west);
\draw[arr] (e)--(f); \draw[arr] (f)--(g); \draw[arr] (g)--(h);
\draw[arr, dashed] (d)--(x);
\draw[arr, dashed] (g.east) -- ++(4mm,0) |- (y.east);
\end{tikzpicture}
\caption{Device OTA state machine (abridged). Dashed: failure paths (\texttt{FAILED} may also be reached from \texttt{OFFERED} and \texttt{DOWNLOADING}).}
\label{fig:state}
\end{figure}

\begin{table}[t]
\caption{Manifest checks on the device and the reason reported with \texttt{FAILED}.}
\label{tab:manifest}
\centering\small
\begin{tabular}{@{}L{3.5cm} L{3.6cm}@{}}
\toprule
Condition & Reason \\
\midrule
Wrong device id; encoding not Base64; zero size or counts; hash not 64 hex characters; chunk count inconsistent with size; running version below the minimum & \kode{manifes_tidak_sah} \\
Version code not above the running one and downgrade not allowed & \kode{versi_turun} \\
Image larger than the target slot & \kode{ukuran_melebihi_slot} \\
Download deadline exceeded & \kode{unduh_tidak_lengkap} \\
Whole-image SHA-256 differs & \kode{hash_tidak_cocok} \\
Flash write error & \kode{tulis_flash_gagal} \\
\bottomrule
\end{tabular}
\end{table}

\begin{figure}[t]
\centering
\resizebox{\columnwidth}{!}{\begin{tikzpicture}[x=1cm,y=1cm,
  life/.style={dashed, gray},
  m/.style={-{Stealth[length=1.6mm]}},
  t/.style={font=\scriptsize, fill=white, inner sep=1pt}]
\node[font=\small\bfseries] at (0.6,0.4) {Platform};
\node[font=\small\bfseries] at (7.0,0.4) {Device};
\draw[life] (0.6,0.1) -- (0.6,-6.6);
\draw[life] (7.0,0.1) -- (7.0,-6.6);
\draw[m] (0.6,-0.4) -- node[t]{\texttt{ota/offer} (manifest)} (7.0,-0.4);
\draw[m] (7.0,-0.9) -- node[t]{\texttt{ota/status} OFFERED, DOWNLOADING} (0.6,-0.9);
\draw[m] (0.6,-1.5) -- node[t]{\texttt{ota/chunk} seq $0..N{-}1$ (rate-limited)} (7.0,-1.5);
\draw[m] (7.0,-2.0) -- node[t]{\texttt{ota/ack} per chunk} (0.6,-2.0);
\draw[m] (7.0,-2.6) -- node[t]{VERIFYING, READY\_TO\_BOOT} (0.6,-2.6);
\draw[m] (7.0,-3.2) -- node[t]{REBOOTING} (0.6,-3.2);
\draw (7.0,-3.7) node[right,font=\scriptsize]{reboot, new slot};
\draw[m] (7.0,-4.3) -- node[t]{SELF\_TEST} (0.6,-4.3);
\draw[m] (7.0,-4.9) -- node[t]{CONFIRMED (success)} (0.6,-4.9);
\draw[m,dashed] (7.0,-5.5) -- node[t]{ROLLED\_BACK, then CONFIRMED (rollback\_selesai)} (0.6,-5.5);
\end{tikzpicture}}
\caption{Message sequence of a successful OTA (solid) and the rollback alternative (dashed).}
\label{fig:seq}
\end{figure}

\subsection{Chunk Assembly on the Device}
Chunks may be duplicated (QoS~1) or arrive out of order. The protocol library assembles them with these rules: a chunk is rejected if its campaign or total is wrong, its Base64 is invalid, its length differs from the expected length (all chunks have the manifest size except the last, which is shorter), or its SHA-256 differs from the one it carries. A valid chunk with a sequence number already written or already held is a duplicate (acknowledged, ignored). A valid chunk ahead of the next expected number is held in memory if it lies within a reorder window (16 chunks); when the missing chunk arrives, all consecutive held chunks are released together. Only in-order blocks are handed to the flash writer, and the whole-image SHA-256 is updated over exactly that in-order stream. Thus flash is always written sequentially, duplicates and reordering cannot corrupt the image, and the final hash is computed without re-reading flash.

\subsection{Rollback-Aware Result Handling}
Before rebooting, the device stores a small record in non-volatile memory (campaign id, target version, previous version, self-test deadline, and whether a rollback has already been reported). After boot, the library decides from the running version whether to run the self-test (running the target) or to report a rollback (still running the old version). The platform treats the first terminal state of a campaign as final:
\begin{itemize}
\item If the campaign is \texttt{ROLLED\_BACK}, a later \texttt{CONFIRMED} with reason \kode{rollback_selesai} (the old image running normally again) only sets a flag \kode{rollback_dikonfirmasi}; it never turns the result into a success.
\item Late or duplicated status messages after a terminal state do not change the result.
\end{itemize}
A device that has not reached a terminal state and sends nothing for \kode{OTA_STALL_SECONDS} is flagged as stalled when read.

\subsection{Security}
Write operations (upload, campaign creation, firmware download) require an \texttt{x-admin-token} header. If the server has no token (or one shorter than 12 characters) all writes are refused rather than allowed, so a misconfigured deployment fails closed. The token comparison runs in constant time. CORS can be restricted to the dashboard's origin. The firmware download endpoint is also protected because firmware images can contain secrets. An early version of the dashboard exposed an unauthenticated upload endpoint at a publicly visible URL; this is fixed.

%=====================================================================
\section{Adaptation to Azure Cosmos DB for MongoDB}\label{sec:cosmos}
Tests run by the team against the deployed system showed that the database is Azure Cosmos DB for MongoDB, not a stock MongoDB. Two properties of the service required changes:
\begin{enumerate}
\item \textbf{Sorting requires an index.} A query that sorted campaigns by an unindexed field failed with the service's message that the index path for the order-by item is excluded. All list endpoints whose result sets are small (campaigns, OTA events, counters, CSV exports) now fetch without a database sort and order the rows in the program; the remaining database sorts use indexed fields (\texttt{version\_code}, receive time of dead letters, effective time of telemetry).
\item \textbf{Document size limit (2~MB).} Storing a firmware image as one document would fail for images above 2~MB, which is plausible for an ESP32 firmware. Images are stored as 512~KB pieces in \kode{firmware_chunks} with a unique \texttt{(id, idx)} index; reads reassemble them in index order. Older single-document images in \kode{firmware_blobs} remain readable.
\end{enumerate}
Unique indexes on Cosmos DB can only be created on empty collections; therefore each new collection is created fresh by the service at start-up instead of changing the key of an existing one. The automated end-to-end suite runs on a stock MongoDB; behaviour on Cosmos DB was verified by the team through the tests described in Section~\ref{sec:verif}. Throughput limits (request units) were not characterized; uploading large firmware to a low-throughput account may be throttled.

%=====================================================================
\section{Dashboard}\label{sec:dash}
The dashboard has six functional parts (Table~\ref{tab:dash}); Figures~\ref{fig:dash1} and~\ref{fig:dash2} are screenshots of the deployed dashboard connected to the Azure backend (the interface language is Indonesian).

\begin{table}[t]
\caption{Dashboard parts and their data sources.}
\label{tab:dash}
\centering\small
\begin{tabular}{@{}l L{3.4cm} L{2.4cm}@{}}
\toprule
Part & Content & Source \\
\midrule
D1 & Device status: online, offline (announced), lost & \kode{/devices} \\
D2 & Firmware version from telemetry; active slot & \kode{/devices} \\
D3 & Inference scores over time; filters; label distribution; latency & \kode{/telemetry/inference} \\
D4 & OTA progress per device & \kode{/ota/campaigns} \\
D5 & Counters; dead letters & \kode{/ingest/...} \\
D6 & Active alarms and history & \kode{/telemetry/alarm} \\
\bottomrule
\end{tabular}
\end{table}

\paragraph{Device status rules (D1).} A device is \emph{online} if it is not announced offline and its last message is younger than \kode{DEVICE_LOST_SECONDS}. A latest state of \texttt{offline} with reason \texttt{shutdown} is shown as \emph{offline (announced)}; \texttt{offline} with any other reason (for example the broker-issued will), or silence beyond the threshold, is \emph{lost}. If telemetry arrived later than an \texttt{offline} state (with 2~s tolerance) the device is considered back online. The firmware version shown is the one the device reports in its own messages, not the version recorded at upload time.

\paragraph{Inference view (D3).} The view shows up to the 500 most recent inferences of a chosen device, filtered by time window, by data source (real, synthetic or both) and by mode (live or replay). It shows the label distribution, the last label, the number flagged out-of-range, and the mean and 95th-percentile device-reported inference latency (linear interpolation). With at most six classes there is one line per class score; with more than six classes the chart shows a single line, the highest score, because twelve lines were unreadable (Figure~\ref{fig:dash1}, left, shows the twelve-line version before this change).

\paragraph{Alarms (D6).} ``Active'' is defined as warning or critical alarms received within the last \kode{ALARM_AKTIF_MENIT} minutes. This is our provisional definition and must be reconciled with the contract.

\paragraph{Output hygiene.} Every value taken from the server (device ids, labels, descriptions, reasons) is HTML-escaped before it enters the page; an automated check feeds an alarm message containing a \verb|<script>| element and confirms that it appears as text. The Edge Impulse panel inherited from an earlier practicum, which displayed a status ``Dummy Ready'' and a button that only called \texttt{alert()}, is relabelled \textbf{SIMULATION}.

\begin{figure*}[t]
\centering
\includegraphics[height=7.4cm]{dash_status.png}\hfill\includegraphics[height=7.4cm]{dash_penerimaan.png}
\caption{Dashboard connected to Azure. Left: status of the 5A device \texttt{kelas-a-sim} (flagged synthetic, replay mode), 58 inferences over 12 classes, label distribution and score chart. Right: ingestion counters and the most recent dead letters, produced by the validation tests described in Section~\ref{sec:verif}.}
\label{fig:dash1}
\end{figure*}

\begin{figure*}[t]
\centering
\includegraphics[height=6.4cm]{dash_ota.png}\hfill\includegraphics[height=6.4cm]{dash_progres.png}
\caption{Firmware management and OTA progress. Test campaigns \texttt{uji-ota-*} ended \texttt{CONFIRMED} with 5 of 5 chunks; six campaigns to device \texttt{g07-b01} ended \texttt{OFFER\_TIMEOUT} because the device never answered the manifest.}
\label{fig:dash2}
\end{figure*}

\paragraph{Observations from the screenshots.} (i) Device \texttt{kelas-a-sim} is shown as lost with the detail \texttt{state offline (jembatan\_berhenti)}: the reason \texttt{jembatan\_berhenti} (``bridge stopped'') comes from 5A's publishing program and is not among the contract's reasons (\texttt{boot}, \texttt{will}, \texttt{shutdown}); it must be added to the contract or replaced. (ii) The counters (64 accepted, 11 rejected, 3 duplicates, 0 out-of-range) include the deliberate validation test messages of 17--18 December and earlier traffic, so they are not an error rate of real devices. (iii) The campaigns to \texttt{g07-b01} are unexplained: the device may not implement the contract's OTA, may use a different tenant or topic, or may be off; we have not investigated further.

%=====================================================================
\section{Statistics and Automatic Reporting}\label{sec:report}
\subsection{Pipeline}
A single command (\texttt{jalankan\_laporan.py}) runs seven stages; each stage writes its intermediate files next to the report so that every number can be traced:
\begin{enumerate}
\item \emph{Query} the HTTP API for a period (UTC dates, inclusive), with optional device filter and a choice of excluding, including or selecting only synthetic data; telemetry is paged in blocks of 1000 rows by moving the upper time bound and deduplicating by \texttt{(device\_id, msg\_id)}. Raw responses are saved.
\item \emph{Aggregate} into whitespace-separated \texttt{.dat} files, one per figure.
\item \emph{Compute statistics} into \texttt{stat.json} (sorted keys, no volatile fields), whose SHA-256 is recorded.
\item \emph{Plot} with gnuplot scripts that contain no result numbers; if a period has no data a placeholder figure is generated.
\item \emph{Generate} \texttt{nilai.tex}: one \texttt{\textbackslash newcommand} for each scalar and for each table body, produced only from \texttt{stat.json}.
\item \emph{Typeset} with pdfLaTeX (shell escape disabled), twice; the template contains no result numbers and compiles on its own with zero placeholders. Method constants (confidence level 95, percentile 95, expected-count threshold 5, deviation threshold 24~h) are carried in \texttt{stat.json} and reach the text through macros as well.
\item \emph{Hash} the PDF.
\end{enumerate}

\subsection{Statistical Methods}
Let $x_{(1)}\le\dots\le x_{(n)}$ be sorted data. Percentiles use linear interpolation: for $k=(n-1)p$,
\begin{equation}
Q(p)=x_{(\lfloor k\rfloor+1)}+(k-\lfloor k\rfloor)\bigl(x_{(\lceil k\rceil+1)}-x_{(\lfloor k\rfloor+1)}\bigr).
\end{equation}
\paragraph{Rejection rate} $r=k/n$ with the Wilson interval \cite{wilson}
\begin{equation}
\frac{\hat p+\frac{z^2}{2n}\pm z\sqrt{\frac{\hat p(1-\hat p)}{n}+\frac{z^2}{4n^2}}}{1+\frac{z^2}{n}},\quad z=1.96.
\end{equation}
\paragraph{Availability.} From the \texttt{state/online} messages of a device the timeline is cut into intervals; time with status online counts as up, time with status offline as down. Observation starts at the first state message in the period and ends at the period end or at generation time, whichever is earlier. Devices without state messages are reported as ``no state data'' instead of as zero or 100\,\%.
\paragraph{End-to-end latency.} $\Delta t=t_{\text{receive}}-t_{\text{device}}$, only for messages with a synchronized clock and without the deviation flag; median, 95th percentile, maximum, and the count of negative values (device clock ahead) are reported, together with the number of excluded messages.
\paragraph{Accuracy and confusion matrix} (only if ground-truth labels were sent): accuracy with a Wilson interval, the confusion matrix over the model's class list plus any unexpected labels, and per-class precision, recall and F1 (shown as undefined when the denominator is zero).
\paragraph{Comparison between devices} running the same firmware version (at least 20 observations each). For label frequencies, a chi-square test of homogeneity on the device-by-label table,
\begin{equation}
\chi^2=\sum_{i,j}\frac{(O_{ij}-E_{ij})^2}{E_{ij}},\quad E_{ij}=\frac{R_iC_j}{n},\quad \nu=(r-1)(c-1),
\end{equation}
with $p=Q(\nu/2,\chi^2/2)$, the regularized upper incomplete gamma function evaluated by series for $x<a+1$ and by a continued fraction otherwise. The effect size is Cram\'er's $V=\sqrt{\chi^2/(n\min(r-1,c-1))}$ \cite{cramer}, with a percentile bootstrap interval \cite{efron} (500 parametric resamples from the per-device label proportions, fixed seed). The fraction of cells with expected count below five is reported with each test.
For maximum class score and device-reported inference latency between two devices, the Mann--Whitney $U$ test \cite{mw} with mid-ranks for ties, the normal approximation with tie-corrected variance and continuity correction,
\begin{equation}
\sigma_U^2=\frac{n_1n_2}{12}\Bigl[(N+1)-\frac{\sum_g(t_g^3-t_g)}{N(N-1)}\Bigr],\;
z=\frac{|U-\mu_U|-0.5}{\sigma_U},
\end{equation}
and Cliff's $\delta=P(X>Y)-P(X<Y)$ \cite{cliff} computed in $O((n+m)\log m)$ by binary search, with a percentile bootstrap interval (1000 resamples, at most 1500 evenly spaced observations per group, fixed seed derived from the comparison's description). All $m$ $p$-values of the report are adjusted by the Holm procedure \cite{holm}:
\begin{equation}
p^{\text{adj}}_{(i)}=\min\Bigl(1,\max_{j\le i}(m-j+1)\,p_{(j)}\Bigr).
\end{equation}
The report text states hypotheses, the independence assumption (which is probably violated for consecutive messages of one device, making $p$-values too small), the expected-count assumption, the number of comparisons, and that a large $p$ does not mean ``no difference''.

\subsection{Verification and Reproducibility of the Statistics}
The implementations of the chi-square survival function, the chi-square statistic with its $p$-value, the Mann--Whitney $U$ and $p$, and Cliff's $\delta$ were compared with \texttt{scipy} and with brute-force computation: the largest difference of chi-square survival values over a grid of 30 points was $6.7\times10^{-16}$; the chi-square statistics, degrees of freedom and $p$-values, the Mann--Whitney $U$ values and $p$-values (eight digits), and Cliff's $\delta$ were identical; the Wilson interval for $5/10$ and the Holm adjustment of $(0.01,0.04,0.03)$ matched textbook values. Running the pipeline twice on the same data, period and generation time produced byte-identical \texttt{stat.json} and \texttt{nilai.tex}. The PDF hash is not stable, because gnuplot's Cairo output embeds each figure's creation time and pdfTeX copies it; the metadata page therefore prints the \texttt{stat.json} hash as the stable reference.

\subsection{Template-Injection Hardening}
Text from the database (labels, firmware strings, device names, reasons) is escaped for the characters \texttt{\textbackslash\ \{\ \}\ \$\ \&\ \#\ \^{}\ \_\ \%\ \~{}\ <\ >\ |} and control characters are removed, before being written to \texttt{nilai.tex}; pdfLaTeX runs with \texttt{-no-shell-escape}. A test sends labels and firmware versions containing \verb|\input{/etc/passwd}| and \verb|\write18{id}| and checks that only the escaped form reaches \texttt{nilai.tex}, that the PDF is produced, and that shell escape was off: all seven checks of that script pass, and the strings appear in the PDF as plain text.

\subsection{Example Output (Synthetic Data)}
Figures~\ref{fig:ex1} and~\ref{fig:ex2} show the figures produced by the pipeline from synthetic test data (four simulated devices replaying 58 dataset rows each, plus OTA campaigns). They illustrate the format only; the axis labels are in Indonesian, as emitted by the pipeline's gnuplot scripts. Because every simulated device replays the same 58 rows, its label distribution and accuracy are, by construction, identical and perfect; these figures say nothing about the model's generalization.

\begin{figure*}[t]
\centering
\includegraphics[width=0.32\textwidth]{penerimaan.pdf}\hfill
\includegraphics[width=0.32\textwidth]{ketersediaan.pdf}\hfill
\includegraphics[width=0.32\textwidth]{sebaran.pdf}
\caption{Pipeline output on synthetic data: messages per hour (accepted, rejected, duplicates), proportion of time online per device, and label frequencies per device.}
\label{fig:ex1}
\end{figure*}

\begin{figure}[t]
\centering
\includegraphics[width=0.48\columnwidth]{latensi.pdf}\hfill
\includegraphics[width=0.48\columnwidth]{ota.pdf}
\caption{Pipeline output on synthetic data: cumulative distribution of end-to-end latency per device, and mean time spent in each OTA state.}
\label{fig:ex2}
\end{figure}

\begin{lstlisting}[caption={Excerpt of a generated \texttt{stat.json} (synthetic data).},label={lst:stat}]
"penerimaan": {"total": {"tiba": 252, "diterima": 252,
  "ditolak": 0, "duplikat": 0, "di_luar_rentang": 0,
  "laju_penolakan": 0.0,
  "laju_penolakan_ci95": [0.0, 0.015015]}},
"latensi_e2e": {"keseluruhan": {"n": 232, "median": 505.0,
  "p95": 954.2, "maks": 1009.0, "n_negatif": 0}}
\end{lstlisting}

\paragraph{A limitation visible in the example.} In the synthetic comparison the four devices are identical, so $\chi^2=0$ and $V=0$, yet the percentile bootstrap interval for $V$ is about $[0.17,0.27]$ and does not contain the estimate. This is a known property of bounding a non-negative statistic at zero: resampling a perfectly homogeneous table produces positive $V$ by chance. The interval should therefore be read cautiously when the estimate is close to zero; a bias-corrected estimator or a permutation-based interval would be better and is listed as future work. The same example also reports 42\,\% of table cells with expected counts below five, which the report flags as a violation of the chi-square assumption.

%=====================================================================
\section{Integration with Class 5A}\label{sec:5a}
\subsection{What 5A Has Built}
The latest archive from 5A (project \texttt{IOT\_5A\_13}) contains: dataset D1 (58 experiments, 432 engineered features, labels in 12 classes), a classifier P1 (logistic regression) trained and evaluated in Python with its metrics and confusion matrix, an exported Rust model (\texttt{model.rs}), an inference routine (\texttt{inferensi.rs}), reference vectors for an on-device check, and a bare-metal \texttt{esp-hal} firmware skeleton. The 12 classes, in score order, are \texttt{ace-0.1}, \texttt{ace-0.1-eth-0.1}, \texttt{ace-0.1-eth-0.3}, \texttt{ace-0.1-eth-1}, \texttt{ace-0.3}, \texttt{ace-0.3-eth-0.1}, \texttt{ace-1}, \texttt{ace-1-eth-0.1}, \texttt{air}, \texttt{eth-0.1}, \texttt{eth-0.3}, \texttt{eth-1}. In that archive, the networking, telemetry and OTA source files and the partition table were empty (zero bytes). An earlier archive from 5A belonged to a previous practicum (ThingsBoard transport, a different three-class model) and is not relevant to this assignment; it also contained credentials written in source code, which we reported to 5A with the recommendation to rotate them and to move them out of the repository.

\subsection{Integration Package}
Because the device cannot yet speak the contract, 5C prepared a package (Table~\ref{tab:pkg}). The design goal was that the logic most likely to be wrong, the protocol, can be tested away from hardware and then reused unchanged on the device.

\begin{table}[t]
\caption{Integration package delivered to 5A.}
\label{tab:pkg}
\centering\small
\begin{tabular}{@{}L{2.5cm} L{4.9cm}@{}}
\toprule
Item & Purpose \\
\midrule
\kode{KONTRAK_v1.0.md} & One document merging the MQTT and OTA contracts, class list and reason codes, with real example messages and a table of decisions still open; ready for both groups to sign \\
\texttt{protokol5c} & \texttt{no\_std}+\texttt{alloc} Rust crate: JSON message builders for all topics, \texttt{msg\_id} generator, manifest checks, idempotent chunk assembler, persistent OTA record, boot-time decision, self-test helper; 16 unit tests; also builds without the \texttt{std} feature \\
\texttt{replay\_d1} & Simulated device: runs 5A's own \texttt{model.rs} and \texttt{inferensi.rs} (included by path, no copies) on D1 and speaks the full contract: telemetry, health, retained state with will, OTA with rollback scenario \\
Guide & Step-by-step instructions, a map from 5A's empty modules to library functions, and a checklist \\
\bottomrule
\end{tabular}
\end{table}

The message identifier is \texttt{\{device\}-\{boot:06\}-\{sequence:09\}}, where the boot counter is kept in non-volatile memory and incremented at each restart, so that identifiers do not repeat when the in-memory sequence restarts. The will message is registered at connect time with its own identifier (\texttt{\{device\}-\{boot:06\}-will}).

\subsection{Model Parity Check}
Before using 5A's model on the PC, \texttt{replay\_d1} compares its output with 5A's reference vectors: all 58 of 58 predicted classes equal the reference classes, with a maximum score difference of $9.1\times10^{-4}$ (consistent with a quantized model versus a floating-point reference). This establishes that the simulated device runs 5A's logic and not a re-implementation.

\subsection{End-to-End Results With 5A's Model}
A 14-check suite starts four instances of the simulated device against the platform: 58 inferences accepted with zero dead letters; every message has 12 scores and a label consistent with its index; ground-truth labels and record ids stored; device shown online with firmware and mode taken from telemetry; OTA success with the ten-state order verified from stored events; rollback scenario ending \texttt{ROLLED\_BACK} with the rollback-confirmed flag; a downgrade manifest refused by the device with \texttt{versi\_turun}; a killed process producing the will (\texttt{offline}/\texttt{will}, shown as lost); and a clean exit shown as offline (announced). All 14 pass. In total accuracy terms the replayed model classifies 58 of 58 rows correctly, but this is replay of the data the model was fitted on and is \emph{not} its generalization accuracy (5A's leave-one-group-out metrics are in their archive).

\subsection{Defect Found Through the Simulated Device}
The first run of the suite showed a cleanly exiting device as ``lost'' rather than ``offline (announced)''. The cause was in the simulated device: it queued the DISCONNECT packet but the process ended before it was sent, so the broker treated the connection as dropped and published the will, overwriting the \texttt{shutdown} state. The fix is to wait until the DISCONNECT is actually transmitted. The same pitfall applies to any firmware that goes to sleep or restarts after publishing a shutdown state, and it is stated in the contract document.

%=====================================================================
\section{Verification}\label{sec:verif}
\subsection{Test Inventory}
Table~\ref{tab:inv} lists every test activity. ``Local'' means run by us on a stock MongoDB and a local broker; ``team'' means run by group members against the deployed Azure system.

\begin{table*}[t]
\caption{Test inventory and results.}
\label{tab:inv}
\centering\small
\begin{tabular}{@{}l L{3.4cm} l L{7.4cm} L{2.6cm}@{}}
\toprule
ID & Scope & Where & What is checked & Result \\
\midrule
U1 & Backend unit tests & local & Validation of the five assignment cases (not JSON, unknown version, missing field with name, device id mismatch, oversize), wrong types, class-specific requirements, equal channel/ADC lengths, label rules & 9/9 \\
U2 & \texttt{protokol5c} unit tests & local & Time conversion, \texttt{msg\_id}, every message builder, manifest rules, assembler (ordered, duplicated, shuffled, corrupt, out-of-window, wrong length, hash mismatch), boot decision, self-test; plus a \texttt{no\_std} build & 16/16 \\
S1 & Statistics vs \texttt{scipy} & local & See Section~\ref{sec:report} & match \\
E1 & Platform end-to-end suite & local & Ingestion counters and reasons; tenant filter; label flags; effective time and deviation flag; raw and state storage; schema endpoint; token protection; upload, download and hash; duplicate version code; chunking of 5000-byte and 1.3~MB images; success, rollback, stall, offer timeout; registry CSV; device status classes; alarm sanitation; time filters; configuration endpoint & 51/51 \\
E2 & Suite with 5A's model & local & Section~\ref{sec:5a} & 14/14 \\
E3 & Report reproducibility & local & Two runs, same inputs & identical \texttt{stat.json}, \texttt{nilai.tex} \\
E4 & Injection check & local & Section~\ref{sec:report} & 7/7 \\
E5 & Dashboard rendering & local & Page rendered in a DOM emulator against real API output: device table, dropdown, chart datasets, alarms, counters, no executable markup & as expected \\
T1 & Ingestion script (7 messages) & team, Azure & 1 valid, 1 duplicate, 5 invalid (one per reason) & arrived 7 = 1+5+1, as expected \\
T2 & OTA script with simulated device & team, Azure & Upload, campaign, chunk delivery, acks, ten states & \texttt{CONFIRMED}, 5/5 chunks, three campaigns \\
T3 & Live dashboard with 5A's own simulated publisher (\texttt{kelas-a-sim}) & team, Azure & 58 inferences over 12 classes visible & observed (screenshots) \\
\bottomrule
\end{tabular}
\end{table*}

The two PowerShell scripts used for T1 and T2 were also run under PowerShell~7 against the local stack; the team ran them under Windows PowerShell~5.1. An initial display problem in T1 (empty table because the shell did not unroll a JSON array) was caused by the script, not by the service, and was fixed.

\subsection{Defects Found by Testing}
Table~\ref{tab:defects} lists defects and design problems that testing exposed, with their resolution.

\begin{table*}[t]
\caption{Defects and problems found, and what was done.}
\label{tab:defects}
\centering\small
\begin{tabular}{@{}L{5.0cm} L{4.6cm} L{6.2cm}@{}}
\toprule
Finding & Effect & Resolution \\
\midrule
Legacy dashboard showed a ``Prediction'' computed by a temperature rule in JavaScript & Rule output displayed as model output & Removed; the Edge Impulse panel is labelled SIMULATION \\
Unauthenticated OTA upload at a public URL & Anyone could upload firmware & Token required; refuse writes if no token configured \\
Firmware list kept in memory, files on container disk & Lost on restart & Registry and files in the database with SHA-256 \\
Invalid payloads silently dropped; missing fields converted to zero & No evidence; fake zeros in statistics & Dead letters, counters; required fields validated, no zero filling \\
No deduplication; subscriptions installed once & Duplicate rows; lost subscriptions after reconnect & Unique indexes; subscriptions on every connection acknowledgement \\
Server values inserted into the page without escaping & Cross-site scripting via firmware description or device id & Escaping in dashboard and LaTeX \\
Backend accepted all tenants of a public broker & Other groups' data stored & Tenant filter \\
Order-by on an unindexed field (Cosmos DB) & Request failed & Sorting moved to the program \\
Firmware stored as one document & Exceeds 2~MB document limit & 512~KB pieces \\
Simulated device exited without sending DISCONNECT & Will overwrote the shutdown state & Wait for DISCONNECT transmission \\
Script display of JSON arrays under Windows PowerShell~5.1 & Empty tables in script output & Force enumeration in the script \\
Broker connection timeouts on one laptop (suspected unusable IPv6 route behind a VPN client; connecting by IPv4 address fixed it) & Backend could not reach the broker during testing & \kode{MQTT_PREFER_IPV4} option \\
Percentile bootstrap interval for Cram\'er's $V$ excludes estimate near zero & Misleading interval in homogeneous data & Documented; improved method listed as future work \\
End-to-end latency of the multi-device burst test inflated by server queueing & 0.5--1.7~s medians unrelated to devices & Documented in the report text; see Section~\ref{sec:limits} \\
\bottomrule
\end{tabular}
\end{table*}

\subsection{What Has Not Been Verified}
\begin{itemize}
\item Any session with a physical ESP32-S3: telemetry, retained state and will from real hardware, and clock synchronization.
\item OTA to real hardware and a genuine rollback with a deliberately failing image.
\item A telemetry session of about 30 minutes with an induced network interruption, and the associated evidence of deduplication at the database level.
\item TLS and per-device credentials on the broker; the public broker has no access control.
\item Throughput under Cosmos DB request-unit limits, and the automatic report generator against the group's Cosmos DB and on Windows.
\end{itemize}

%=====================================================================
\section{Security and Integrity}
\paragraph{Secrets.} The database connection string, OTA token and MQTT credentials are read from the environment; the \texttt{.env} file is excluded from version control and from the container build context. Device firmware must not contain credentials; this was the case in 5A's earlier project, and our contract guide recommends build-time injection from a file that is not committed.
\paragraph{Untrusted input.} Every field arriving from a device is validated, size-limited, escaped on output (HTML and LaTeX) and, for alarms, stripped of control characters and truncated to 200 characters.
\paragraph{Fail-closed defaults.} Writes are refused without a token; if tenant filtering is not configured the service prints a warning.
\paragraph{Data integrity.} Synthetic data (from simulated devices or from 5A's publishing program) carry \texttt{synthetic=true}, are filtered by default out of the report, and are visibly tagged in the dashboard. Nothing in this report presents synthetic data as hardware measurements.
\paragraph{Public broker.} While the broker is public, anyone can read OTA chunks and publish on any topic. Until a broker with authentication and per-device access control is provided, OTA to real devices should not be treated as secure.

%=====================================================================
\section{Limitations, Open Decisions and Future Work}\label{sec:limits}
\subsection{Limitations}
\begin{itemize}
\item \textbf{Single event loop.} MQTT messages are processed one at a time, each with up to three database writes. In a synthetic burst of four devices at 20~ms spacing, medians of end-to-end latency reached 0.5--1~s because messages queued in the server. This reflects server queueing, not device behaviour, and would be reduced by batching or a worker pool.
\item \textbf{Latency semantics.} End-to-end latency depends on device clock accuracy; negative values are possible and counted.
\item \textbf{Independence.} Statistical tests treat observations as independent; consecutive messages from one device are not. Interval widths and $p$-values should be read with that in mind.
\item \textbf{OTA delivery.} No retransmission of lost chunks and no batched acknowledgements.
\item \textbf{Counters and synthetic data.} Hourly counters do not distinguish synthetic from real messages.
\item \textbf{Availability.} Computed only from state messages; a device that never sends state has no availability value.
\end{itemize}

\subsection{Open Decisions}
Table~\ref{tab:open} lists what needs a decision from 5A, the lecturer or both.

\begin{table}[t]
\caption{Open decisions.}
\label{tab:open}
\centering\small
\begin{tabular}{@{}L{3.6cm} L{3.7cm}@{}}
\toprule
Decision & Current provisional value \\
\midrule
Broker address, credentials, TLS & public broker, none \\
Tenant name; \texttt{device\_id} format & group tenant; free \\
State reasons & \texttt{boot}, \texttt{will}, \texttt{shutdown}; 5A also uses \texttt{jembatan\_berhenti} \\
Definition of ``active alarm'' & warning/critical within 10~min \\
Valid ranges (V8) & Section~\ref{sec:ingest} \\
Meaning of inference latency & time of the prediction call only \\
Milestone dates of the assignment & blank in the assignment text \\
Acceptability of a document store for the schema evidence & to be confirmed with the lecturer \\
\bottomrule
\end{tabular}
\end{table}

\subsection{Roadmap}
\begin{enumerate}
\item Freeze and sign the contract; obtain the broker and tenant.
\item 5A implements networking, telemetry and OTA on the device using the protocol crate; a staged bring-up (one inference message, then state and will, then OTA with a small image) is described in the integration guide, checking the dead-letter list after each step.
\item Run the 30-minute session with an induced interruption and the rollback test with a failing image; generate the real report with synthetic data excluded.
\item Improve the platform: worker pool or batching for ingestion, chunk retransmission, a better interval for $V$, and a counter split between synthetic and real data.
\end{enumerate}

%=====================================================================
\section{Conclusion}
The 5C platform now covers ingestion, validation, deduplication, tenant filtering, OTA with rollback-aware results, a dashboard, and a reproducible reporting pipeline, and it has been exercised end-to-end against 5A's own model through a simulated device and against the deployed Azure system through team-run tests. What remains is the part that only hardware can prove: a real ESP32-S3 speaking the contract, real OTA with a real rollback, and a real measurement session. Until then, the figures in this report describe the platform's behaviour with simulated devices and must not be read as device performance.

\appendices
\section{HTTP Endpoints}
\begin{center}
\captionof{table}{HTTP endpoints. ``T'' means an admin token is required.}\label{tab:endpoint}
\small
\begin{tabular}{@{}l L{4.8cm} c@{}}
\toprule
Method & Path & T \\
\midrule
POST & \kode{/ota/upload} & yes \\
GET & \kode{/ota/list}, \kode{/ota/latest} & --- \\
GET & \kode{/ota/download/{id}} & yes \\
POST & \kode{/ota/campaigns} & yes \\
GET & \kode{/ota/campaigns}, \kode{/ota/events}, \kode{/ota/registri.csv} & --- \\
GET & \kode{/ingest/penghitung}, \kode{/ingest/penghitung.csv} & --- \\
GET & \kode{/ingest/surat-mati}, \kode{/ingest/surat_mati.csv} & --- \\
GET & \kode{/ingest/skema}, \kode{/ingest/konfigurasi} & --- \\
GET & \kode{/devices} & --- \\
GET & \kode{/telemetry/{kind}} (\texttt{inference}, \texttt{raw}, \texttt{health}, \texttt{alarm}, \texttt{state}) with \texttt{device\_id}, \texttt{mode}, \texttt{synthetic}, \texttt{dari\_ms}, \texttt{sampai\_ms}, \texttt{limit} & --- \\
GET/POST & \kode{/data}, \kode{/} (legacy) & --- \\
\bottomrule
\end{tabular}
\end{center}
Read endpoints are public in the present deployment; they expose no secrets, but they do expose measurement data.

\section{Message Examples}\label{app:examples}
Real messages captured from the simulated device and the platform (scores and data shortened).
\begin{lstlisting}[caption={\texttt{state/online} (also the shape of the will with \texttt{offline}/\texttt{will}).}]
{"alasan":"boot","device_id":"sim-5a-01","fw_version":"0.1.0","mode":"replay","msg_id":"sim-5a-01-000001-000000001","schema_version":"1.0","slot_aktif":"A","status":"online","synthetic":true,"ts":"2026-12-21T03:21:22Z","ts_sync":true,"uptime_ms":2}
\end{lstlisting}
\begin{lstlisting}[caption={\texttt{telemetry/inference} (12 scores in the real message).}]
{"device_id":"sim-5a-01","fw_version":"0.1.0","label":"air","label_benar":"air","label_idx":8,"latensi_inferensi_us":5,"mode":"replay","model_id":"P1-logreg-int8-8dd2981d","msg_id":"sim-5a-01-000001-000000003","rekaman_id":"100","schema_version":"1.0","skor":[0.001954,0.000041,0.0,"... 12 values ..."],"sumber_cuplikan":"D1:day-1-morning:baris00000","synthetic":true,"ts":"2026-12-21T03:21:22Z","ts_sync":true,"tugas":"klasifikasi","uptime_ms":2}
\end{lstlisting}
\begin{lstlisting}[caption={\texttt{ota/offer} (manifest, from the platform).}]
{"schema_version":"1.0","campaign_id":"ota-20261221-fcaaa6","device_id":"sim-5a-01","ts":"2026-12-21T03:21:26Z","fw_version":"0.2.0","fw_version_code":2,"fw_sha256":"c799e74b...9e7b10","fw_size_byte":2500,"chunk_size_byte":1024,"chunk_count":3,"chunk_encoding":"base64","min_fw_version_code":0,"allow_downgrade":false,"timeout_unduh_s":300,"timeout_self_test_s":60}
\end{lstlisting}
\begin{lstlisting}[caption={\texttt{ota/status} during verification (from the device).}]
{"alasan":null,"campaign_id":"ota-20261221-fcaaa6","chunk_diterima":3,"chunk_total":3,"device_id":"sim-5a-01","fw_version_berjalan":"0.1.0","fw_version_sasaran":"0.2.0","msg_id":"sim-5a-01-000001-000000063","schema_version":"1.0","slot_aktif":"A","slot_sasaran":"B","state":"VERIFYING","state_sebelumnya":"DOWNLOADING","synthetic":true,"ts":"2026-12-21T03:21:26Z","ts_sync":true}
\end{lstlisting}

\section{Source Metadata}\label{app:hash}
\begin{center}
\captionof{table}{Files underlying this report (full SHA-256 in four lines).}\label{tab:hash}
\small
\begin{tabular}{@{}l r l@{}}
\toprule
File & Bytes & SHA-256 \\
\midrule
\kode{main.rs} & 16.415 & \hashblok{2bb1aff9e7b9f3f7}{f26dad5319611360}{6584923b4069ae12}{b37fab8fe10088a8} \\
\kode{ingest.rs} & 34.708 & \hashblok{c833ca110a622640}{894741d152991a36}{d22eef9269c2ccb5}{ec2523da7b76a6dd} \\
\kode{ota.rs} & 30.029 & \hashblok{beb6620e6bfa55f1}{6e7c6dfd369b1ae6}{565bc7ff9de0e786}{31232260773d4733} \\
\kode{index.html} & 41.255 & \hashblok{ea681c03a762ad7a}{d88490cf0d7d6e28}{74b0ff11c3ade436}{2b40831ff5ba9078} \\
\kode{jalankan_laporan.py} & 35.254 & \hashblok{a67e36e98f3ec863}{44936ff0da70a10d}{a04fb32b56c51ea0}{a798764f595b8085} \\
\kode{replay_d1/main.rs} & 18.432 & \hashblok{f48460dbe59121c9}{44146f6148c5417f}{dc84b49cc4e082f3}{67c06d9866d9e220} \\
\bottomrule
\end{tabular}
\end{center}

\section{Evidence Timeline}
\begin{center}
\captionof{table}{Dated evidence available in the project artefacts.}\label{tab:time}
\small
\begin{tabular}{@{}L{2.3cm} L{5.0cm}@{}}
\toprule
Date (UTC) & Evidence \\
\midrule
17 Dec 2026, 22:02--22:10 & Dead letters from validation test messages (screenshot of dead-letter table) \\
18 Dec 2026 & Campaign identifiers of two \texttt{CONFIRMED} OTA tests (\texttt{ota-20261218-*}) \\
19 Dec 2026 & Campaign identifier of a third \texttt{CONFIRMED} test (\texttt{ota-20261219-*}) \\
21 Dec 2026 & Six \texttt{OFFER\_TIMEOUT} campaigns to \texttt{g07-b01}; dashboard screenshot with \texttt{kelas-a-sim} \\
\bottomrule
\end{tabular}
\end{center}

\begin{thebibliography}{99}
\bibitem{panduan} A. Radhy, \textit{Collaborative IoT Assignment Guide for Classes 5A and 5C: An Integrated IoT System for Gas-Sensor Inference} (in Indonesian), assignment document, 85 pp.
\bibitem{contoh} \textit{Coffee-Grade Model Benchmark: Persisted Floating-Point and Quantized Inference on a PC and ESP32-S3}, example project report, 10 pp.
\bibitem{rfc3339} G. Klyne and C. Newman, ``Date and Time on the Internet: Timestamps,'' RFC~3339, 2002.
\bibitem{wilson} E. B. Wilson, ``Probable inference, the law of succession, and statistical inference,'' \textit{J. Amer. Statist. Assoc.}, vol.~22, no.~158, pp.~209--212, 1927.
\bibitem{mw} H. B. Mann and D. R. Whitney, ``On a test of whether one of two random variables is stochastically larger than the other,'' \textit{Ann. Math. Statist.}, vol.~18, no.~1, pp.~50--60, 1947.
\bibitem{cliff} N. Cliff, ``Dominance statistics: Ordinal analyses to answer ordinal questions,'' \textit{Psychol. Bull.}, vol.~114, no.~3, pp.~494--509, 1993.
\bibitem{holm} S. Holm, ``A simple sequentially rejective multiple test procedure,'' \textit{Scand. J. Statist.}, vol.~6, no.~2, pp.~65--70, 1979.
\bibitem{cramer} H. Cram\'er, \textit{Mathematical Methods of Statistics}. Princeton, NJ: Princeton Univ. Press, 1946.
\bibitem{efron} B. Efron, ``Bootstrap methods: Another look at the jackknife,'' \textit{Ann. Statist.}, vol.~7, no.~1, pp.~1--26, 1979.
\end{thebibliography}

\end{document}
