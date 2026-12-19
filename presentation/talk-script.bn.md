# Talk script (বাংলা)

`presentation/talk-script.md`-এর বাংলা অনুবাদ, একই ক্রমে ৫৬টি main-deck slide অনুযায়ী।
Technical term-গুলো ইংরেজিতে রাখা হয়েছে। `*(short path)*` চিহ্নিত slide-গুলো ~২০ মিনিটের
`\ifshort` version-এর অংশ। প্রতিটি measured number slide-এর generated macro থেকে আসে;
appendix-এর notes `presentation/appendix/`-এ আছে।

## Slide 1 — When Do Page Indexes Help Apache Iceberg?

স্বাগতম। Paper-টি একটা নির্দিষ্ট প্রশ্ন করে: একটি Apache Iceberg table-এ optional Parquet page index কখন সত্যিই উপকার করে? Paper-এর version মাত্র পাঁচ পৃষ্ঠার ঘন লেখা; এই talk-এ আমরা শূন্য থেকে background গুছিয়ে দেখাব — যেসব software engineer programming, API, database-as-a-user আর git জানেন কিন্তু data engineering কম জানেন তাদের জন্য — তারপর experiment আর সৎ উত্তর দেখাব। Slide-এর প্রতিটি measured number paper-এর CSV থেকে তৈরি macro থেকে আসে; শেখানোর toy example-গুলো toy example হিসেবেই চিহ্নিত। সময়: ০.৫ মিনিট।

## Slide 2 — The question, in one sentence *(short path)*

পুরো talk-টা আসলে এই এক slide-এ। প্রশ্নটা সংকীর্ণ: একটি Apache Iceberg table-এ optional Parquet page index কখন সত্যিই সাহায্য করে? পুরো talk জুড়ে আমরা একটি running example ব্যবহার করব: ১২-সারির একটা `orders` table আর একটা date-range query। Table-টা toy data, কোনো measurement নয়; পরে প্রতিটি measured number paper-এর generated macro থেকে আসবে। এখন চারটি শব্দ ঠিক করে নিই: data lake, page, page index, আর Iceberg ও Parquet-এর নাম। সম্ভাব্য প্রশ্ন: "Database-এর মতো index করলে হয় না?" সংক্ষিপ্ত উত্তর: data lake হলো bulk storage-এ রাখা file, database-এর B-tree-তে রাখা row নয়; কী metadata তার ওপরে আছে সেটা আমরা দেখব। Analogy: page index হলো notebook-এর প্রতিটি পৃষ্ঠার প্রথম ও শেষ entry চিহ্নিত করে রাখা। সময়: ১.০ মিনিট।

## Slide 3 — Why "read less data" is the whole game

Analytics-এর খরচ আর দেরির মূল কারণ বুঝিয়ে নিই। একটা analytical query হয়তো লক্ষ লক্ষ row ঘেঁটে একটা ছোট aggregate বের করে; তখন আসল খরচ হলো byte পড়া আর decode করা। Diagram-টা ১২-সারির toy example, measurement নয়। Analogy: এমন remote API যেটা প্রতি megabyte-এ bill করে; সীমাবদ্ধতা: engine-গুলো CPU-তে decode-ও করে, আর শুধু byte নয়, correctness আর freshness-ও জরুরি। সম্ভাব্য প্রশ্ন: "Storage system নিজেই matching row খুঁজে দেয় না কেন?" কারণ object storage-এ file থাকে opaque; row খুঁজতে file-এর ভিতরে বা পাশে metadata দরকার। সময়: ১.০ মিনিট।

## Slide 4 — Object storage in two minutes

Object storage নিয়ে দুই মিনিট, কারণ পরের প্রতিটি optimization আসলে byte range এড়ানোর চেষ্টা। Object immutable; পুরো object বা তার byte range পড়া যায়; byte আর request দুটোরই দাম দিতে হয়; listing cheap directory scan নয়। Diagram-এ একটা bucket-এ opaque file আর একটা ranged read দেখানো হয়েছে। এটা toy diagram। Analogy: বিশাল immutable key-value store; সীমাবদ্ধতা: object store-এ metadata API আর consistency থাকে, কিন্তু table semantics থাকে না। সম্ভাব্য প্রশ্ন: "Database ব্যবহার করলেই তো হয়?" তার উত্তর পরের slide-এ। সময়: ০.৭৫ মিনিট।

## Slide 5 — Database vs data lake: what is missing when data is just files

Table format যেমন Iceberg যেসব ফাঁক পূরণ করে সেগুলো বলি: atomicity, schema evolution আর statistics/planning। মূল কথা database খারাপ তা নয়; data lake আগে cheap, shared, open file-কে প্রাধান্য দেয়, তারপর তার ওপরে table behavior যোগ করে। Table-টা সাধারণ তুলনা, কোনো measurement নয়। সম্ভাব্য প্রশ্ন: "আমার cloud warehouse কি এটা করে না?" করে, warehouse হলো database; lakehouse চেষ্টা করে open file-এর ওপর এই guarantee-গুলো আনতে। সময়: ০.৭৫ মিনিট।

## Slide 6 — Legend: how to read the diagrams

আসল diagram-গুলো শুরুর আগে দর্শককে visual ভাষাটা চিনিয়ে দিই। নীল সবসময় Iceberg-level metadata; কমলা Parquet-level structure; সবুজ মানে pruning-এ রাখা বা বাঁচানো; লাল/ভার্মিলিয়ন মানে খরচ; ধূসর নিরপেক্ষ; হ্যাচিং মানে বাদ দেওয়া। রঙের সঙ্গে label আর pattern-ও থাকে। এখানে pruning-এর মানে ঠিক করি: metadata দেখে সিদ্ধান্ত নেওয়া যে কোনো data query-র সঙ্গে মিলতে পারে না, তাই reader সেটা skip করতে পারে। সম্ভাব্য প্রশ্ন: "শুধু লাল/সবুজ কেন নয়?" কারণ colorblind দর্শককেও পড়তে হবে, তাই label আর pattern একই তথ্য বহন করে। সময়: ০.৭৫ মিনিট।

## Slide 7 — Recap: Section 1

প্রথম section এক বাক্যে শেষ করি আর পরের দিকে ইশারা করি। আমরা এখনো কোনো file-এর ভিতরের গঠন explain করিনি; পরের section ১২-সারির একটা table থেকে শুরু করে এক এক layer যোগ করবে। সম্ভাব্য প্রশ্ন নেই; দর্শকের মুখ দেখে বুঝে নিই। সময়: ০.৫ মিনিট।

## Slide 8 — Where we are: Data engineering 101

Data engineering 101 শুরু হয় workload-এর ধরন দিয়ে। বেশিরভাগ application engineer transactional দিকটা চেনেন: একটা REST call বা SQL update key ধরে কয়েকটা row ছোঁয়। Analytics উল্টো প্রশ্ন করে: অনেক row scan করে, কিন্তু সাধারণত কয়েকটা column। Diagram-টা একটা toy তুলনা। সম্ভাব্য প্রশ্ন: "Analytics সবসময় বড় হয়?" না; আকারের চেয়ে ধরনটা বেশি জরুরি। এজন্যই পরের slide-এ file কীভাবে সাজানো থাকে। সময়: ১.০ মিনিট।

## Slide 9 — Row storage vs column storage *(short path)*

একই চারটি toy row-কে দুই physical layout-এ দেখাই। বাঁদিকে প্রতিটি row একসঙ্গে; ডানদিকে সব `order_id`, সব `order_date` আর সব `amount` আলাদা দলে। আমাদের report query-র দরকার `order_date` আর `amount`, তাই column storage reader-কে শুধু ওই দলগুলো ছুঁতে দেয়, বাকিগুলো বাদ। Analogy: পূর্ণ form বনাম বিষয়ভিত্তিক folder; সীমাবদ্ধতা: point update বা একক row পড়া কঠিন হয়ে যায়। সম্ভাব্য প্রশ্ন: "সবকিছুতেই column store কেন নয়?" উত্তর: transactional update ভুগবে। সময়: ১.২৫ মিনিট।

## Slide 10 — Parquet from scratch, part 1: file -> row groups -> column chunks

উপর থেকে file-টা গড়ি। File মানে সমতল row-এর স্তূপ নয়; সেটা row group-এ ভাগ, আর প্রতিটি row group-এ প্রতিটি column আলাদা column chunk হিসেবে থাকে। Toy `orders` table-এ row group 1-এ তিনটি chunk: order_id, order_date, amount। এটাই শুধু দরকারি column পড়ার চাবি। Diagram-এ toy আকার ব্যবহার করা হয়েছে। সম্ভাব্য প্রশ্ন: "row group-এর আকার কে ঠিক করে?" Writer ঠিক করে; পরে দেখব কেন এটা জরুরি। সময়: ১.২৫ মিনিট।

## Slide 11 — Parquet from scratch, part 2: pages and the footer *(short path)*

পরের layer যোগ করি। Column chunk নিজেরা আবার page-এ ভাগ হয়: encoded value-এর ছোট block। File-এর শেষে থাকে footer, যেটা মানচিত্র: কোন row group, কোন column chunk কোথায় আছে আর তার summary তথ্য কী। পুরো talk-এর মূল বাক্য: reader data page পড়ার আগে মানচিত্রটা দেখতে পারে। Analogy: সূচিপত্র আর বইয়ের পেছনের index; সীমাবদ্ধতা: মানচিত্র পড়তে seek আর byte লাগে। সম্ভাব্য প্রশ্ন: "ফাইলের শেষে কেন?" Parquet format footer সেখানেই রাখে; reader শেষে গিয়ে খোলে। সময়: ১.২৫ মিনিট।

## Slide 12 — Compression and encoding in one slide

ধারণাটা ধরে রাখি, codec-এর খুঁটিনাটি দরকার নেই। Encoding value-স্তরে: dictionary encoding বারবার আসা value-কে ছোট id বানায়; run-length encoding একই রকম পরপর value-কে একসঙ্গে রাখে। Compression byte-স্তরে: zlib/zstd/snappy encoded stream-কে চেপে দেয়। Toy example-এ চারটি value তিনটি dictionary reference আর তারপর ছোট byte হয়ে যায়। এটা জরুরি কারণ pruning metadata নিয়ে কাজ করে, compressed data page-এর ভিতর না দেখে। সম্ভাব্য প্রশ্ন: "Compressed হলে min/max কীভাবে কাজ করে?" Footer compressed data page থেকে আলাদা করে statistics রাখে। সময়: ১.০ মিনিট।

## Slide 13 — Min/max statistics: the index at the back of the book *(short path)*

গত তিনটি slide-এর ফল এখানে। প্রতিটি chunk (row group বা page) এর একটা range আছে: তার সবচেয়ে ছোট আর সবচেয়ে বড় value। Predicate হলো query filter, এখানে তারিখের window। Range আর window যদি না মেলে, ওই chunk-এর কোনো row মিলতে পারে না, তাই reader chunk-টা skip করে। Toy page-গুলোতে page 1 window-এর বাইরে, page 2 আর 3 ওভারল্যাপ করে। Selectivity-র মানে predicate যত অংশ row রেখে দেয়; পরের slide-এ ২টি page ৩টির মধ্যে রাখা দেখানো হবে। Analogy: বইয়ের পেছনের index আর box-এর bounding box; সীমাবদ্ধতা: missing/truncated/NULL/NaN stats কখনো prune করে না। সম্ভাব্য প্রশ্ন: "Stats মিথ্যা হলে?" Format আর আমাদের measurement driver exactness নিয়ে রক্ষণশীল; Section 4-এ আরও বলব। সময়: ১.২৫ মিনিট।

## Slide 14 — Recap: Section 2

এক বাক্যে recap: Parquet-এ layer থাকে, আর footer এই layer-গুলোর range metadata বহন করে। ক্রমটা যাচাই করি: file → row groups → column chunks → pages, আর শেষে footer। আমরা এখনো Iceberg নিয়ে কথা বলিনি; পরের section বলবে শুধু file কেন table নয় আর Iceberg কী যোগ করে। সময়: ০.৫ মিনিট।

## Slide 15 — Check your understanding (Section 2)

দর্শককে জিজ্ঞাসা করি, দ্বিতীয় overlay-তে উত্তর দেখাই। Q1: দুই column মানে দুই column chunk, বাকি দশটা নয়। Q2: footer হলো মানচিত্র আর statistics; data page খোলার আগে সেটা পড়ি। Q3: exact bound প্রমাণ করলে page skip করি; bound না থাকলে বা অনিশ্চিত হলে page রাখি। সম্ভাব্য বিভ্রান্তি: "statistics" বনাম "metadata"; statistics হলো min/max মানগুলো। সময়: ০.৭৫ মিনিট।

## Slide 16 — Where we are: why files are not tables

Table format যেমন Iceberg যেসব ফাঁক ভরে তা বলি: atomicity, schema evolution আর দ্রুত listing। মূল কথা database খারাপ নয়; data lake আগে cheap, shared, open file-কে গুরুত্ব দেয়, তারপর তার ওপর table behavior বসায়। Table সাধারণ তুলনা, measurement নয়। সম্ভাব্য প্রশ্ন: "আমার cloud warehouse কি এটা করে না?" হ্যাঁ, warehouse হলো database; lakehouse open file-এর ওপর এগুলো আনার চেষ্টা করে। সময়: ০.৭৫ মিনিট।

## Slide 17 — Iceberg adds a metadata layer (and snapshots ≈ git commits) *(short path)*

Metadata tree-টা উপর থেকে হাঁটি: table metadata current snapshot-কে দেখায়; snapshot manifest list-কে দেখায়; manifest list manifest-এর নাম দেয়; manifest data file আর তাদের statistics দেয়। Snapshot immutable, তাই writer নতুন snapshot বানানোর সময় reader পুরনো snapshot পড়তে পারে। Git commit-এর analogy কাজ করে: commit tree-কে দেখায়, immutable, parent থাকে। সীমাবদ্ধতা: data snapshot-এ line-by-line diff নেই; file share বা add হয়, patch হয় না; pointer swap করে catalog service। সম্ভাব্য প্রশ্ন: "Switch কীভাবে atomic?" Catalog current snapshot pointer এক compare-and-swap-এ বদলায়; পরের slide-এ। সময়: ১.২৫ মিনিট।

## Slide 18 — Manifests: where the min/max statistics live

Manifest হলো data file-এর তালিকা, প্রতিটি column-এর bound আর count সহ। Iceberg এখান থেকেই file-level min/max statistics পায়, file খোলার আগে filter করতে। Toy `orders`-এ f1-এর তারিখ 01-01 থেকে 01-02, f2-এর 01-03 থেকে 01-06। Planner predicate-কে bound-এর সঙ্গে তুলনা করে, বাঁচা file খোলে। Manifest list পুরো manifest-কে summarize করতে পারে, তাই planner manifest না পড়েই পুরোটা skip করতে পারে। Analogy: parcel manifest, প্রতিটি বাক্সে ছোট-বড় মানের লেবেল; সীমাবদ্ধতা: statistics per file/chunk/page, per row নয়; চওড়া range-এর file-এ ছোট মিল লুকাতে পারে। সম্ভাব্য প্রশ্ন: "Count কী কাজে?" Row count আর null count সাহায্য করে; মূল filter bound। সময়: ১.০ মিনিট।

## Slide 19 — Catalog vs query engine: who does what

Catalog প্রতিটি table-এর current pointer রাখে আর commit serialize করে, যাতে দুই writer নীরবে একে অন্যকে হারিয়ে না ফেলে। Query engine metadata পড়ে query plan করে ও execute করে। আমাদের stack-এ catalog Polaris, engine Trino আর Spark। Diagram-এ চারটা ভূমিকা: engine catalog-কে metadata জিজ্ঞাসা করে, object store থেকে file পড়ে; writer নতুন snapshot প্রস্তাব করলে catalog compare-and-swap করে (pointer না বদলালে swap হয় না)। Analogy: pointer-এর database যেখানে CAS; engine হলো compiler ও runtime। সীমাবদ্ধতা: engine নিজেও write/maintain করে, metadata catalog-এ বা object store-এ থাকতে পারে। সম্ভাব্য প্রশ্ন: "দুই writer একসঙ্গে commit করলে?" একটার CAS সফল হয়, অন্যটা replan করে বা safe fail করে। সময়: ১.০ মিনিট।

## Slide 20 — How a query is planned against Iceberg *(short path)*

Scan planning SQL আর snapshot থেকে ঠিক করে কোন file খুলতে হবে। `orders` example-এ পাঁচ ধাপ: SQL আসে; engine catalog-কে current snapshot জিজ্ঞাসা করে; manifest list ও manifest পড়ে; predicate-এর সঙ্গে প্রতিটি file-এর bound মেলায়; শেষে বাঁচা file খোলে। Toy data-তে f1 (01-01..01-02) বাদ পড়ে, f2 খোলে। এটাই Section 4-এর pruning ladder-এর প্রথম ধাপ। Analogy: build system index দেখে ঠিক করে কোন input file খুলবে; সীমাবদ্ধতা: বাস্তব planning partition, sort order, delete file-ও দেখে — toy example সেসব বাদ দিয়েছে। সম্ভাব্য প্রশ্ন: "Catalog কি pruning করে?" না, engine করে; catalog metadata দেয়। সময়: ১.২৫ মিনিট।

## Slide 21 — Delete files in one slide

Iceberg-এ বড় file rewrite না করে row-level পরিবর্তন দরকার, তাই delete file থাকে: metadata যা existing data file-এর row-কে deleted চিহ্নিত করে, scan-এর সময় প্রয়োগ হয়। Position delete (file Y-এর row X) আর equality delete (কোনো value মিললে) দুই ধরনেরই আছে। Toy diagram-এ এক data file আর এক delete চিহ্ন মিলে row 1,2,4 দেয়। Analogy: পড়ার সময় প্রয়োগ করা tombstone log; সীমাবদ্ধতা: physical removal হয় না, আর equality delete value-ভিত্তিক। সম্ভাব্য প্রশ্ন: "Page pruning-এ delete খেয়াল রাখতে হয়?" হ্যাঁ; ভুল করে delete-অপসারিত row skip করা বা delete-করা row রেখে দেওয়া correctness bug; measurement driver Iceberg semantics রক্ষা করে। সময়: ০.৭৫ মিনিট।

## Slide 22 — Recap: Section 3

এক বাক্যে recap: Iceberg একটি file-সমষ্টিকে table বানায় — immutable snapshot tree, manifest আর statistics রাখে, catalog commit পাহারা দেয় আর query engine পড়ে। পরের sectionে pruning ladder স্পষ্ট করব আর দেখব sorting কেন page range বদলে দেয়। সময়: ০.৫ মিনিট।

## Slide 23 — Check your understanding (Section 3)

Section 3-এর তিনটি বড় ধারণা যাচাই করি। Q1 snapshot বনাম manifest: snapshot হলো immutable state pointer; manifest হলো bound-সহ file-এর তালিকা। Q2 catalog CAS: commit serialize করে। Q3 delete file scan-এর সময় apply হয়, তাই correctness-এর অংশ। সম্ভাব্য বিভ্রান্তি: catalog-কে "database" বলা — সেটা pointer রাখে, data নয়। সময়: ০.৭৫ মিনিট।

## Slide 24 — Where we are: the pruning ladder *(short path)*

পুরো talk-এর কেন্দ্রীয় ধারণা: query পুরো table থেকে শুরু করে file, তারপর row group, তারপর page, শেষে row-এ নামে। প্রতিটি ধাপে ভিন্ন metadata আর প্রায়ই ভিন্ন software: L1 file-level Iceberg manifest, L2 row group-level Parquet footer statistics, L3 page-level page index, শেষে reader row decode করে। প্রতিটি ধাপের প্রশ্ন এক: এই অংশে মিলে যাওয়া row থাকতে পারে কি? না হলে skip, নিশ্চিত না হলে রাখো। Analogy: বইয়ের index → সূচিপত্র → পৃষ্ঠার শিরোনাম; সীমাবদ্ধতা: এখানে প্রতিটি ধাপ conservative হতে হবে। সময়: ১.০ মিনিট।

## Slide 25 — Pruning step by step: files, then row groups *(short path)*

দুই ধাপে দেখাই। ধাপ ১: manifest bound অনুযায়ী f1 বাদ (তারিখ 01-01..01-02 window-এর বাইরে); f2 থাকে। ধাপ ২: f2-এর ভিতরে footer statistics বলে row group A (শুধু 01-03) আর B (01-04..01-06); A বাদ, B থাকে। এটি funnel-এর L1/L2 অংশ, দুটোই আগে শেখা min/max statistics ব্যবহার করে। Toy মানগুলো mechanism বোঝাতে বানানো। সম্ভাব্য প্রশ্ন: "f1-এ row group skip হলো না কেন?" L1-ই তাকে অপ্রয়োজনীয় প্রমাণ করেছে, তাই খোলার দরকার নেই। সময়: ১.২৫ মিনিট।

## Slide 26 — Pruning step by step: pages *(short path)*

বাঁচা row group B-তে (01-04..01-06) page index প্রতি page-এর bound রাখে। একই window 01-04..01-05-এ page 1-এ শুধু 01-04, page 2-তে 01-05, page 3-এ 01-06; তাই page 1 ও 2 মেলে, page 3 বাদ পড়ে। ইতিমধ্যে খরচের দিকটা দেখা যাচ্ছে: page index পড়তেই byte লাগে, আর index না থাকলে L3 সম্ভব নয়। Toy data। সম্ভাব্য প্রশ্ন: "এক page-এ মিশ্র তারিখ থাকলে?" Range চওড়া হয় আর page থেকে যেতে পারে; sorting-ই range সরু করে। সময়: ১.২৫ মিনিট।

## Slide 27 — Why sorting changes everything *(short path)*

Page তখনই বাদ পড়ে যখন তার value range predicate window মিস করে। Predicate column ধরে physical sort order বদলালে range সরু ও অ-ওভারল্যাপিং হয়। বাঁ প্যানেলে চারটি page-এরই চওড়া range, window-এর সঙ্গে সবগুলোর overlap — একটাও বাদ যায় না। ডান প্যানেলে sorted হওয়ার পর page 1–2 window-এর বাইরে (skip), page 3–4 ওভারল্যাপ করে (keep)। Analogy: এলোমেলো তাক প্রতিটি বাক্স দেখতে বাধ্য করে; সাজানো তাক সঠিক range-এ লাফ দিতে দেয়; সীমাবদ্ধতা: sorting তৈরি ও রক্ষণাবেক্ষণ rewrite দিয়ে করতে হয়; diagram শুধু জ্যামিতি, measured range নয়। সম্ভাব্য প্রশ্ন: "সব query-তে sorting কি সাহায্য করে?" Sort column বা তার সঙ্গে correlated column-এ করে; অসম্পর্কিত column চওড়া থাকতে পারে। সময়: ১.২৫ মিনিট।

## Slide 28 — The small-files problem and file size

অনেক ছোট file small-files problem তৈরি করে: প্রতিটি file-এর নিজের footer আর খোলার খরচ, আর ছোট file planner-কে skip করার সুযোগ কম দেয়। Compaction (rewrite job) ছোট file-কে বড় file-এ pack করে; maintenance হলো এসব background table job-এর সাধারণ নাম। বড় file file-level pruning ভালো করে আর page-কে payoff-এর জায়গা দেয়; খুব বেশি ছোট file per-file overhead ও request বাড়ায়। এটা operational যুক্তি, measurement নয়। Analogy: LSM-tree compaction ছোট sorted run-কে বড় করে; সীমাবদ্ধতা: table compaction নিজের snapshot/commit-সহ আলাদা maintenance job, database engine-এর মতো স্বয়ংক্রিয় background merge নয়। সম্ভাব্য প্রশ্ন: "File কত বড় হওয়া উচিত?" Trade-off: বড় file file pruning ভালো করে কিন্তু page-level কাজের গুরুত্ব বাড়ায়; paper কয়েকটি আকার পরীক্ষা করেছে। সময়: ০.৭৫ মিনিট।

## Slide 29 — False positives are fine; false negatives are bugs *(short path)*

Pruning দুই দিকে ভুল হতে পারে: false positive — reader এমন chunk রাখে যেখানে মিল নেই; কাজ নষ্ট হয় কিন্তু ফল ঠিক থাকে। False negative — reader এমন chunk বাদ দেয় যেখানে মিলের row ছিল; ভুল ফল আসে, যা গ্রহণযোগ্য নয়। আমাদের measurement driver conservative: NULL (missing) আর NaN (not-a-number) কোনো comparison মেলে না; missing, truncated বা inexact statistics কখনো chunk-কে অপ্রয়োজনীয় প্রমাণ করে না। Analogy: Bloom filter বা cache invalidation — false hit কাজ বাড়ায়, false miss ভুল উত্তর দেয়; সীমাবদ্ধতা: এখানে কোনো false negative সহ্য নয়, তাই অনিশ্চিত metadata chunk রাখে। সময়: ১.০ মিনিট।

## Slide 30 — Recap: Section 4

এক বাক্যে recap: pruning হলো table → file → row group → page-এর metadata পরীক্ষার সিঁড়ি; sorting page range সরু করে আর conservative নিয়ম ফল ঠিক রাখে। পরের section page index-এর নিজের গঠন আর আমাদের মাপার পদ্ধতি ব্যাখ্যা করবে। সময়: ০.৫ মিনিট।

## Slide 31 — Check your understanding (Section 4)

Q1: L1 (file) Iceberg manifest ব্যবহার করে; L2 (row group) Parquet footer statistics; L3 (page) page index। Q2: sorting page range সরু ও অ-ওভারল্যাপিং করে, তাই বেশিরভাগ page predicate window-এর বাইরে পড়ে; unsorted page চওড়া range-এ ওভারল্যাপ করে। Q3: এমন page বাদ দেওয়া যেখানে আসলেই মিলের row ছিল সেটা false negative — correctness bug; অপ্রয়োজনীয় page রাখা শুধু false positive (অতিরিক্ত কাজ)। সময়: ০.৭৫ মিনিট।

## Slide 32 — Where we are: the page-level index *(short path)*

Page index হলো column chunk-এ যুক্ত optional metadata। ColumnIndex প্রতি page-এর min/max bound (আর optional null count) রাখে; OffsetIndex প্রতি page-এর byte offset, compressed size আর first row index রাখে। দুটোই footer-এর কাছে থাকে; ColumnIndex থাকলে OffsetIndex থাকতেই হয়, তবে OffsetIndex একা থাকতে পারে। Toy diagram-এ তিনটি page, তাদের range আর দুটো structure-এর ভূমিকা দেখানো হয়েছে। Field-এর নিয়ম Parquet documentation ও `parquet.thrift` থেকে যাচাই করা। সম্ভাব্য প্রশ্ন: "এগুলো কোথায় থাকে?" Footer-এর কাছে, row group থেকে আলাদা; location/length ColumnChunk metadata-তে থাকে। সময়: ১.২৫ মিনিট।

## Slide 33 — How page skipping works across columns *(short path)*

Page skipping-এর সূক্ষ্ম দিক: pruning predicate column-এ হয়, কিন্তু একটি row একাধিক column জুড়ে থাকে। Toy data-তে `order_date`-এর page 2 (rows 3–4) বাঁচে; OffsetIndex সেই row range-কে অন্য column-এর page-এ মেলায়, তাই `amount` ও `order_id`-র শুধু page 2 পড়া হয়, page 1 ও 3 বাদ। Parquet documentation স্পষ্ট বলে: এক column-এ যে row skip হয়, অন্য column-গুলোতেও সেই row skip করতে হবে; একই row group-এর OffsetIndex-গুলো একসঙ্গে রাখা থাকে। Toy data, alignment দেখাতে বানানো। সম্ভাব্য প্রশ্ন: "অন্য column-এর page যদি rows 2–5 জুড়ে থাকে?" তাহলে সেটা rows 3–4-এর সঙ্গে ওভারল্যাপ করে এবং পড়তে হয়; alignment value দিয়ে নয়, row range দিয়ে। সময়: ১.২৫ মিনিট।

## Slide 34 — What page pruning saves and what it costs *(short path)*

Page pruning বিনামূল্যে নয়: ColumnIndex ও OffsetIndex পড়তে byte লাগে, decode-এ CPU লাগে, read-গুলো ছোট ও বেশি সংখ্যায় হতে পারে, আর index প্রতিটি খোলা file-এ নামতে হয় — prune হোক বা না হোক। তাই সঠিক মাপকাঠি net benefit: data page skip করে বাঁচানো byte থেকে index আর অতিরিক্ত read-এর byte বাদ দিলে যা থাকে; পাশাপাশি rows decoded আলাদা করে দেখাই। Toy তুলনায় balance scale। Analogy: ছোট lookup fee দিয়ে বড় বাক্স খোলা এড়ানো; সীমাবদ্ধতা: প্রতিটি খোলা file-এ fee দিতে হয়, এমনকি index কিছু প্রমাণ না করলেও। সম্ভাব্য প্রশ্ন: "Index আসলে কত বড়?" পরের slide ও results-এ মেপে দেখাই। সময়: ১.০ মিনিট।

## Slide 35 — The verified status quo: writers and readers *(short path)*

Status-quo-র প্রতিটি ঘর verified source থেকে। আমাদের stack-এ মাপা writer study: Trino 484-এর ৮০টি sampled chunk-এর ০টিতে ColumnIndex/OffsetIndex আছে; Spark/Iceberg 1.12.0-এর ৮০টির সবগুলোতেই দুটো আছে, যা data-chunk byte-এর ০.১০৭–০.১১২%। Readers: Trino 484-এর Iceberg connector column index ব্যবহার করে; Iceberg 1.12.0-এর নিজের Parquet reader শুধু row group filter করে; DuckDB 2.0 page index পড়ে ও লেখে; Athena Iceberg table-এ column indexing support করে। Writers disagree, readers disagree — এজন্যই মাপা দরকার কখন এটা লাভজনক। সম্ভাব্য প্রশ্ন: "Trino-র option কি documented?" Paper pinned Trino 484 source থেকে verified; connector doc-এ option-টা উল্লেখ নেই। সময়: ১.০ মিনিট।

## Slide 36 — Research questions in plain words

RQ1 benefit: file ও row-group pruning-এর ওপরে page pruning কত বেশি data skip করতে পারে? RQ2 dependence: layout, page/row-group/file size, predicate type আর selectivity-র সঙ্গে এটা কীভাবে বদলায়? RQ3 cost: index-এর খরচ কত আর net benefit কি positive? RQ4 status quo: আজকের engine আর writer কী করে, ফাঁক কোথায়? RQ5 design — আলোচনা করি, দাবি করি না: page bound কি Iceberg-side metadata-তে (যেমন Iceberg Puffin side file) রাখা যেত? Puffin দুইটি blob type document করে, custom-type rule নেই; আমরা এটাকে শুধু design হিসেবে দেখি। সম্ভাব্য প্রশ্ন: "Page size tuning করলেই হয় না?" এটা RQ2; results দেখাবে ছোট page limit index byte বেশি খরচ করে। সময়: ০.৭৫ মিনিট।

## Slide 37 — How we measured: a profiler for I/O *(short path)*

Measurement driver একটা I/O profiler: একই file-এ L1 → L2 → L3 toggle করে। L1 Iceberg Java API (`TableScan`) দিয়ে file plan করে; parquet-mr reader option বদলে L2 (footer row-group stats) আর L3 (Java Parquet library-র `ColumnIndexFilter` দিয়ে page index) চালায়। Instrumented input stream byte ও read call গোনে; counter page আর decoded row গোনে। প্রতি scan-এ দুইটি gate: correctness — প্রতিটি level full-scan-এর সমান row count দেয়; accounting — byte = footer + index + data, আর L1 data byte footer-declared chunk size-এর সমান (আলাদা uncounted pass)। কেন wall-clock নয়? Fanless laptop thermally noisy আর local object storage-এ network latency নেই; hardware-independent counter-ই primary evidence। সম্ভাব্য প্রশ্ন: "Measurement driver correctness-এ ফাঁকি দিতে পারে?" সে predicate নিজেই evaluate করে, L0 full-scan baseline চালায়, Trino count-এর সঙ্গে cross-check করে। সময়: ১.০ মিনিট।

## Slide 38 — Recap: Section 5

এক বাক্যে recap: page index per-page bound ও location যোগ করে; page skip করে decode কমাতে পারে কিন্তু index byte খরচ করে, তাই দুই hard gate-এর নিচে net byte ও row মাপি। পরের sectionে সংক্ষেপে LakeIndex কী engineering system, তারপর measured results। সময়: ০.৫ মিনিট।

## Slide 39 — Where we are: what LakeIndex is

Section 6 engineering context, সংক্ষেপে। LakeIndex একটি storage optimization layer: Iceberg metadata, Parquet physical layout আর observed query workload মিলিয়ে sort বা bin-pack rewrite recommend করে ও নিরাপদে apply করে। এটা database, SQL engine, catalog replacement বা নতুন file format নয়। Diagram-এ metadata sync, workload ingest, advisor, maintenance worker, benchmark pipeline। PostgreSQL শুধু LakeIndex-এর operational state রাখে; table-এর authority Iceberg metadata। Analogy: table layout-এর linter/optimizer; সীমাবদ্ধতা: LakeIndex SQL চালায় না, catalog বদলায় না, শুধু storage layout (sort/pack) বদলায়, data model নয়। সম্ভাব্য প্রশ্ন: "Page index ব্যবহার করতে LakeIndex লাগে?" না; paper-এর measurement driver ও ফলাফল সাধারণ Iceberg/Parquet engine নিয়ে; LakeIndex হলো system context আর safe-rewrite গল্প। সময়: ১.০ মিনিট।

## Slide 40 — The advisor: which sort order is worth it?

Advisor তিনটি input মেলায় — Iceberg metadata, Parquet physical layout আর observed query workload — explainable cost model-এ। Threshold policy file থেকে আসে; কোনো machine learning নেই। Output একটি plan, যাতে কোন table, কোন sort order, কেন, আর কত confident, সঙ্গে exact source snapshot। Toy diagram inputs → advisor → plan। অ্যাডভাইজার proposal দেয়; `advisor plan` dry-run by default; মানুষ plan দেখে সিদ্ধান্ত নিতে পারে। সম্ভাব্য প্রশ্ন: "ML কেন নয়?" Domain সীমিত আর explainable plan যাচাই ও নিরাপদে বাতিল করা যায়; paper-এর পরামর্শও measurement-driven। সময়: ০.৭৫ মিনিট।

## Slide 41 — Safe rewrite: invariants software engineers recognize

Software engineer-দের চেনা invariant-গুলো এখানে মূল কথা। Plan then apply: plan exact source snapshot লিখে রাখে; commit-এর আগে table এখনো সেই snapshot-এর সঙ্গে মেলে কি না যাচাই, না মিললে replan বা safe fail। Never change results: একই row, একই delete semantics; partition spec, schema ID আর sort-order metadata রক্ষা পায়। Never delete live files: কোনো live snapshot, branch বা tag যে file দেখায় সেটা মুছবে না। No blind retry: incompatible change safe fail করে; commit অন্ধভাবে retry হয় না। Analogy: immutable snapshot + compare-and-swap + idempotence + referential integrity; সীমাবদ্ধতা: এগুলো code আর test দিয়ে নিশ্চিত করা, database-এর স্বয়ংক্রিয় বৈশিষ্ট্য নয়। সম্ভাব্য প্রশ্ন: "Plan আর apply-এর মাঝে অন্য কেউ commit করলে?" Snapshot check ধরে ফেলে; replan বা fail, নীরবে overwrite নয়। সময়: ১.০ মিনিট।

## Slide 42 — Benchmark pipeline: proving it end to end

Project-এ staged benchmark pipeline আছে: baseline table profile করা, advisor-কে action প্রস্তাব করতে দেওয়া, optimized table-এ copy ও rewrite, দুই variant-এ paired query চালানো, result equivalence যাচাই, আর hard deadline-এর মধ্যে report লেখা। Correctness gate: result আলাদা হলে run fail, speedup রিপোর্ট হয় না। Schematic, measurement নয়। Analogy: staging pipeline-তে regression test; ফল আলাদা হলে fast হলেও change বাতিল। সীমাবদ্ধতা: এটা maintenance-job benchmark, পূর্ণ database benchmark নয়; এক machine-এ সীমিত workload মাপে। সম্ভাব্য প্রশ্ন: "এটা কি paper-এর measurement driver-এর মতো?" না: measurement driver deterministic I/O গোনে research প্রশ্নের উত্তর দিতে; product benchmark end-to-end maintenance মূল্যায়ন। সময়: ০.৭৫ মিনিট।

## Slide 43 — Recap: Section 6

এক বাক্যে recap: LakeIndex metadata আর workload থেকে reviewযোগ্য layout plan বানায় ও নিরাপদে apply করে; correctness আর live-file invariant অলঙ্ঘনীয়। পরের section measured results। সময়: ০.৫ মিনিট।

## Slide 44 — Where we are: what we measured

Results-এর মঞ্চ সাজাই। তিন dataset: TPC-H SF1 lineitem — ৬,০০১,২১৫ row, Trino-written, 16 MiB target file size, page index নেই; TPC-H SF10 — ৫৯,৯৮৬,০৫২ row, শুধু metadata-level pruning potential (footer আর page index থেকে estimate); NYC TLC Yellow Taxi — ৫,৯৭২,১৫০ row (জানুয়ারি–ফেব্রুয়ারি ২০২৪), বাস্তব, skewed, time-correlated। Layout-গুলোতে unsorted, predicate column-এ sorted, ছোট page limit, বড় row group, বড় target file আর z-order আছে; predicate-এ point, বিভিন্ন range selectivity, correlated column আর দুই-column conjunction আছে। Sweep-এর প্রতিটি সংখ্যা committed CSV-র generated macro থেকে; দুই gate সব sweep row-তে সবুজ। সম্ভাব্য প্রশ্ন: "এই dataset কেন?" Synthetic দুই মাপে আর একটা বাস্তব workload; কী বাকি আছে threat slide-এ। সময়: ০.৭৫ মিনিট।

## Slide 45 — RQ1a: a point lookup on sorted SF1 *(short path)*

সবচেয়ে পরিষ্কার উদাহরণ: sorted SF1 table-এ point lookup। L1 file planning একটি file বাছে; L2 তার row group রাখে; page index ৩৬টির মধ্যে ১টি page রাখে। এতে rows decoded ৭০১,২৩৫ থেকে ২০,০০০-এ নামে আর byte ২৪.০% কমে, খরচ শুধু ৯১৬ index byte। Funnel-টা paper-এর measured figure, toy নয়। সম্ভাব্য প্রশ্ন: "Row এত কমলেও byte মাত্র ২৪% কম কেন?" কারণ sorted date column ছোট ও highly compressed; মূল লাভ decoded row/page-এ, byte-এ নয়। সময়: ১.০ মিনিট।

## Slide 46 — RQ1b: selectivity decides the sign of the bytes *(short path)*

Chart-এ log-log scale-এ selectivity-র বিপরীতে L1 আর L3 bytes। Selective range-এ L3 রেখা L1-এর নিচে; রেখা low single-digit percent-এর কাছাকাছি ক্রস করে, আর ১০% আর ৫০%-এ L3 L1-এর ওপরে — অর্থাৎ index data বাঁচানোর চেয়ে বেশি byte খরচ করে। তবু ওই selectivity-তেও rows decoded কমে, যা CPU-bound scan-এ কাজে দেয়। ১০%-এ rows ৭০১,২৩৫ → ৬৬০,০০০; ৫০%-এ ৩,৯৯০,৬৩৬ → ৩,১৭৯,৩৩৫। এটাই slide 34-এর সতর্কতা: net দেখাও, gross নয়। সম্ভাব্য প্রশ্ন: "Crossing কি সর্বজনীন?" এখানে শুধু SF1 sorted-এ মাপা; taxi-তে distribution আলাদা বলে উঁচু selectivity-তেও byte-positive থাকতে পারে। সময়: ১.০ মিনিট।

## Slide 47 — RQ1c: correlated, multi-column, real data, scale *(short path)*

Correlated column প্রায় sort key-এর মতোই কাজ করে: ship date-এ sorted table-এ receipt date window byte-এর বড় অংশ বাঁচায় (৫৫৫,৪৪৯ → ১০৮,৮২৯ B, ৮০.৪%, ৮ page, ১৬০,০০০ row), কারণ receipt date ship date-কে অনুসরণ করে। দুই-column conjunction-এ ship date-এ sort করলেও unclustered discount column চওড়া থাকে, তাই z-order (একাধিক column-এ clustering) conjunction-এ বড় লাভ দেয়: ২২,৭৫২ → ১৩,৯৫৬ B বনাম sorted ৩১৫,৯৭১ → ২৯৯,৬৭৮ B। বাস্তব NYC taxi-তে pickup minute-এ sorted: ২,৬৭৩,৩৫৮ → ৮২৭,০৪৭ B, row ১,০৯০,৩২২ → ৪০,০০০; এমনকি unsorted taxi (Spark-written, page index আছে) ingestion প্রায় time-ordered বলে ১১,৬৬২,৫৫৪ → ৩,৫৫১,৪৯০ B। SF10-এ ১০ গুণ row-এও একই metadata-only আকৃতি: ২৭-এর ৩ page, ৪,৯৪৮ → ৩,৬৯৬ B estimate। Measured macro, toy নয়। সম্ভাব্য প্রশ্ন: "Implicit time order-এর ওপর ভরসা করা যায়?" সাহায্য করে, কিন্তু explicit sorting L1 baseline অনেক নামায়। সময়: ১.০ মিনিট।

## Slide 48 — RQ2: dependence on physical tuning

RQ2 জিজ্ঞাসা করে physical tuning ছবিটা কীভাবে বদলায়। Page-row limit ৫,০০০ বা ২,০০০ করলে page সূক্ষ্ম হয়, কিন্তু index byte data-byte-এর চেয়ে দ্রুত বাড়ে: point L3 মোট ৭,২৯০ / ১১,০৩৯ B বনাম default ৫,১৭২ B; index ৯১৬ → ৩,০৬৪ B at ৫,০০০। ৪ MiB row group হলে L2 row-group pruning-ই আগে অনেকটা কাজ করে: point ১৬,১৬৫ → L2 ১৩,৪৩২ → L3 ১৩,২৩৬; correlated ১% ১৯১,২০৩ → ১৩১,৭৪১। ১২৮ MiB file-এ file-level pruning দুর্বল হয়, L3 তা অনেকটা পুনরুদ্ধার করে: ১৯,২৯৫ → ১০,৪৯৩, index ৪,১০৩। Sorting প্রধান layout factor। ৫,০০০/২,০০০ আর ৪/১২৮ MiB হলো configuration মান, measured output নয়; table-এর সব সংখ্যা macro। সম্ভাব্য প্রশ্ন: "Page ছোট করা উচিত?" SF1 মাপে এই প্রমাণে নয়; ডিফল্ট page geometry রাখাই ভালো, নয়তো নিজের data-তে মেপে সিদ্ধান্ত নাও। সময়: ১.০ মিনিট।

## Slide 49 — RQ3: cost and net benefit *(short path)*

RQ3 হলো খরচের দিক। Spark-written SF1 file-এর page index data-chunk byte-এর ০.১০৭–০.১১২%: প্রতি file-এ ৯,২৫৬–১১,২৭৩ B ColumnIndex আর ৬,৯৪২–৮,৫৩৪ B OffsetIndex; প্রতিটি খোলা file-এ খরচ দিতে হয়, prune হোক বা না হোক। তাই সঠিক মাপকাঠি net byte, L3 minus L1। Selective বা correlated predicate-এ positive; ১০%-এ ৬,৮০৬ → ৭,৫২৯ B আর ৫০%-এ ৩৯,৭৫২ → ৪১,৯১৫ B, অর্থাত্ negative; uncorrelated `l_discount`-এ index ১০,৫১৪ B বাড়ে, কোনো data বাঁচে না। তবু rows decoded কমে: ১০%-এ ৭০১,২৩৫ → ৬৬০,০০০, ৫০%-এ ৩,৯৯০,৬৩৬ → ৩,১৭৯,৩৩৫; point-এ ৯৭.১% পর্যন্ত কমে। CPU-bound scan-এ byte না কমলেও লাভ থাকতে পারে। সম্ভাব্য প্রশ্ন: "Index size জানলেন কীভাবে?" Writer study-তে Trino আর Spark/Iceberg-এর file sample করে ColumnIndex/OffsetIndex byte parse করা হয়েছে। সময়: ০.৭৫ মিনিট।

## Slide 50 — RQ4: status quo and stock-Trino check *(short path)*

Status quo-র দুই অংশ। Writers: Trino 484-এর ৮০টি sampled chunk-এর ০টিতে page index; Spark/Iceberg 1.12.0-এর ৮০টির সবগুলোতেই দুটো, data-chunk byte-এর ০.১০৭–০.১১২%। Readers: Trino 484 column index ব্যবহার করে; Iceberg 1.12.0-এর reader শুধু row-group filter করে; DuckDB 2.0 পড়ে ও লেখে; Athena Iceberg table-এ column indexing support করে। Stock Trino-তে end-to-end point query: unsorted Trino-written table-এ ১৩,০৩২,৯৯৫ B, ৬,০০১,২১৫ row, median ৬৭.০ ms; sorted Spark-written table-এ ৫৩,২৮৫ B, ২০,০০০ row, median ৪২.৩ ms — ৯৯.৬% byte কম। ব্যাখ্যা writer gap: Trino নিজের লেখা file-এ page index না থাকায় page-prune করতে পারে না, Spark-written file-এ পারে। Latency এক laptop-এ, ১ warm-up + ৫ alternating repetition; threat slide দেখুন। সম্ভাব্য প্রশ্ন: "Trino-তে sorting-ই কাজ করছে না page index?" Trino-written file-এ index নেই, তাই sorting file pruning বদলায়; Spark file-এ Trino page index-ও ব্যবহার করে। সময়: ১.০ মিনিট।

## Slide 51 — Threats to validity and what we did not test *(short path)*

Limitation সৎভাবে পড়ি; paper-এও আছে। Local RustFS-এ object-store latency নেই, তাই byte ও row-ই primary evidence; latency শুধু stock Trino-তে secondary। Stream read call HTTP request নয়; Thrift parsing-এর খরচ model করা হয়নি। SF1/SF10 synthetic; taxi বাস্তব কিন্তু তার license-এর explicit open-data ভাষা নেই। আমরা ছয়-query TPC-H end-to-end suite, measurement driver latency repetition, Hilbert clustering আর object-store latency model চালাইনি। Full SQL join/aggregation scope-এর বাইরে; measurement driver শুধু single-table predicate evaluate করে। Byte ও row ratio আমাদের নিয়ন্ত্রিত layout আর stats-এর ওপর নির্ভর; latency-তে network খরচ যোগ হবে যা আমরা মাপিনি — সেটাও বলি। সময়: ০.৭৫ মিনিট।

## Slide 52 — Recap: Section 7 — the honest answer *(short path)*

সৎ এক-বাক্যের উত্তর আর সীমানা দিই। সবচেয়ে শক্ত ও নির্ভরযোগ্য প্রভাব হলো rows decoded আর page কমে যাওয়া; byte সঞ্চয় বাস্তব কিন্তু শর্তসাপেক্ষ; আর প্রথম বাস্তব বাধা writer support, কারণ যে page index কখনো লেখা হয়নি তা ব্যবহার করা যায় না। Page index prune করে rows decoded ৯৭.১% পর্যন্ত কমায় আর selective/correlated predicate-এ sorted বা time-ordered file-এ byte
২৪.০–৮০.৪% কমায়, কিন্তু SF1-এ ১০%+ selectivity, uncorrelated column আর writer index না লেখলে byte net negative হয়। সম্ভাব্য প্রশ্ন: "তাহলে page index ব্যবহার করব?" হ্যাঁ, লেখাও আর ব্যবহারও করো, কিন্তু high-selectivity বা uncorrelated filter-এ byte bill negative হবে বলে আশা করো। সময়: ০.৫ মিনিট।

## Slide 53 — Where we are: rules of thumb for engineers *(short path)*

Results-কে সোমবারের কাজে বদলাই। Writer-এর দিকে: ColumnIndex/OffsetIndex default-এ লেখো, যে column-এ প্রায়ই filter করা হয় সেটা sort করো; page ছোট করার প্রমাণ না থাকলে default page geometry রাখো। Reader-এর দিকে: format page index দিলে তা ব্যবহার করো, আর engine/client সেটা সত্যিই wire করেছে কি না দেখো। উঁচু selectivity, uncorrelated column বা page index না থাকা file-এ byte লাভ আশা করো না; index নিজেই প্রতিটি খোলা file-এ byte খরচ করে। তবু rows decoded কমে, যা CPU-bound scan-এ গুরুত্বপূর্ণ। সর্বোচ্চ leverage? Writer support: Trino এই মুহূর্তে page index লেখে না, তাই তার নিজের file লাভ করতে পারে না। সময়: ১.০ মিনিট।

## Slide 54 — What is still open, and what we would do next

কী বাকি তা স্পষ্ট বলি। Writer support প্রথম বাস্তব ফাঁক; reader support দ্বিতীয়। RQ5 জিজ্ঞাসা করে page bound Iceberg-side metadata-তে এনে planning-এ byte range পর্যন্ত prune করা যায় কি না; Puffin দুইটি blob type document করে, custom-type rule নেই, তাই এটা শুধু design, কোনো engine এটা ব্যবহার করে বলে দাবি নয়। পরের experiment-গুলো ঘোষিত ফাঁক: ছয়-query TPC-H end-to-end, measurement driver latency repetition, Hilbert clustering, object-store latency model। সম্ভাব্য প্রশ্ন: "Iceberg-এ আরও page-level metadata সাহায্য করবে?" সম্ভাবনা আছে, কিন্তু আগে format rule আর engine adapter দরকার। সময়: ০.৫ মিনিট।

## Slide 55 — Recap: Section 8 *(short path)*

লুপ বন্ধ করি: technical ফল শর্তসাপেক্ষ; engineering punchline মূর্ত ও কাজের। দর্শক একটাই জিনিস মনে রাখুক — সীমানাটা: selective/correlated/sorted/index-present বনাম high-selectivity/uncorrelated/index-absent। সময়: ০.৫ মিনিট।

## Slide 56 — Thank you, contact, reproducibility *(short path)*

ধন্যবাদ দিই আর সৎ pointer দিই। Talk-এর সবকিছু paper, generated number আর reproduction package থেকে। Artifact URL draft-এর সময় live নয়, তাই এখনকার pointer হলো repository, `paper/REPRODUCE.md` আর make target-গুলো। যোগাযোগের ঠিকানা লেখকের email। সম্ভাব্য প্রশ্ন: "নিজের laptop-এ reproduce করা যাবে?" Reproduction package-এ command, runtime আর disk use আছে; কিছু experiment-এ local infrastructure up ও seeded থাকা লাগে। সময়: ০.৫ মিনিট।
