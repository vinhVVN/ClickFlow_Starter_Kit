# ClickFlow — Quy trình phát triển và đồng bộ pipeline

Tài liệu dành cho TV1–TV4: từ sửa code trên máy phát triển, kiểm thử, đưa code lên GitHub, nhận code trên worker, đến kiểm tra pipeline trên cluster. Chạy từng bước và lưu kết quả. **Commit giống nhau không có nghĩa dữ liệu, schema hoặc pipeline đã đồng bộ.**

Tài liệu dựa trên code và `configs/cluster.yaml` tại thời điểm biên soạn; trước mỗi lần chạy phải kiểm tra lại nhánh, commit, config, entrypoint và bảng thực tế. Ví dụ máy worker và đường dẫn dưới đây dựa trên kết quả người dùng cung cấp; không suy ra mọi worker hoặc máy chạy Airflow đã cùng cấu hình.

## 1. Hiểu luồng và người phụ trách

```text
Nguồn CSV → staging + manifest → Bronze events → Silver events + DQ + coverage
                                                        │
                                TV3: sessions/products ─┼→ Gold nghiệp vụ → publish → BI
                                                        └→ TV4: EPP features → train → registry
                                                                                   └→ predict
```

| Owner | Phạm vi chính | Cần bàn giao |
|---|---|---|
| TV1 | HDFS, YARN, Spark/Delta, catalog, Thrift, môi trường | Host, quyền, config, phiên bản thực tế và kết quả kiểm tra hạ tầng |
| TV2 | Staging, manifest, Bronze, Silver Events, DQ, coverage, Airflow/Kafka | Batch/source, trạng thái, bảng đầu ra, log, điểm nối cho TV3 |
| TV3 | Session, product, Gold nghiệp vụ, publish và BI | Bảng/cột, grain, coverage, run ID, kiểm thử và điểm nối cho TV4 |
| TV4 | Feature EPP, label, train/evaluate, registry, prediction | Schema, policy/T, nguồn, model version, metric thực và kiểm thử |

CSV nguồn và fixture được phép; không dùng CSV để trao đổi trung gian giữa các job. Giữ event ID ổn định, phân biệt source, ordered funnel và không dùng thông tin tương lai để tạo feature. Đọc code thực tế trước khi kết luận một bước trong sơ đồ đã hoạt động.

## 1A. Hiểu Git trước khi thực hành

Có ba nơi khác nhau: **máy phát triển** là nơi bạn sửa code; **GitHub** lưu repository chung; **worker** có một bản clone riêng để chạy trên cluster. Mỗi nơi có trạng thái riêng.

```text
Máy phát triển                   GitHub                    Worker
sửa file → add → commit → push ───────→ fetch → pull ───────→ kiểm tra commit
```

Ví dụ bên dưới dùng remote `origin` và nhánh `feat/ml-pipeline` vì đó là thông tin đã biết trong phiên làm việc. Trước khi dùng, vẫn phải kiểm tra nhánh và remote hiện tại. Nếu nhóm yêu cầu tạo PR/merge, thực hiện review và merge theo quy trình trước khi worker lấy nhánh đích.

| Từ hoặc lệnh | Là gì? | Thay đổi ở đâu? |
|---|---|---|
| Repository / repo | Thư mục dự án có lịch sử Git. Mỗi máy có clone riêng. | Không phải lệnh. |
| Branch / nhánh | Tên trỏ tới một dòng phát triển, ví dụ `feat/ml-pipeline`. | Nhánh trên từng clone có thể khác nhánh trên GitHub. |
| Commit | Mốc lưu nội dung đã chọn cùng một mã SHA; không phải trạng thái bảng Delta. | Được tạo ở máy chạy `git commit`. |
| `HEAD` | Commit hiện tại mà bạn đang checkout. | Trong clone hiện tại. |
| `origin` | Tên thường dùng cho remote GitHub; chỉ là tên, cần kiểm tra URL bằng `git remote -v`. | Cấu hình của clone hiện tại. |
| `origin/feat/ml-pipeline` | Thông tin về nhánh remote được Git lưu tại clone sau lần fetch gần nhất. | Chỉ là thông tin local, có thể cũ nếu chưa fetch. |
| `git fetch origin` | Tải thông tin commit và cập nhật các nhánh theo dõi remote. | Cập nhật thông tin Git trong clone; không tự đổi file code đang checkout. |
| `git pull --ff-only` | Fetch và cập nhật nhánh hiện tại từ upstream khi có thể fast-forward. | Có thể thay đổi file trong clone đang chạy lệnh; không tự cập nhật clone khác. |
| `git add` | Chọn nội dung sẽ đưa vào commit. | Vùng stage của clone local. |
| `git commit` | Tạo commit từ nội dung đã stage. | Chỉ local cho tới khi push. |
| `git push` | Gửi commit/nhánh local tới remote nếu được phép. | GitHub/remote; không tự cập nhật worker. |

Ví dụ: bạn đã `commit` trên laptop nhưng chưa `push`: GitHub chưa có commit đó nên worker `pull` không nhận được. Bạn đã `push` nhưng worker chưa `pull`: GitHub có code mới, worker vẫn có thể dùng code cũ. Worker đã pull nhưng bảng Delta vẫn có schema cũ: đó là bình thường vì Git không migrate dữ liệu.

### `git fetch origin` là gì?

Chạy tại **shell trong thư mục repo**, ví dụ trên worker:

```bash
cd ~/ClickFlow_Starter_Kit
git fetch origin
```

- `git`: gọi chương trình quản lý phiên bản Git.
- `fetch`: tải thông tin về commit và nhánh từ remote về kho Git của máy hiện tại.
- `origin`: tên remote mà clone này đã cấu hình; thường trỏ tới GitHub của dự án. Kiểm tra bằng `git remote -v`.

Sau `fetch`, Git cập nhật thông tin theo dõi như `origin/feat/ml-pipeline`. Nó **không tự đưa nhánh hiện tại lên commit mới và không sửa các file code đang checkout**. Dùng nó để biết GitHub có gì mới trước khi quyết định cập nhật code.

Ví dụ giả sử worker đang có commit `AAA`, GitHub đã được push commit mới `BBB`:

```text
Trước fetch: worker/HEAD = AAA; origin/feat/ml-pipeline trên worker có thể vẫn ghi AAA
Sau fetch:  worker/HEAD = AAA; origin/feat/ml-pipeline trên worker ghi BBB
Sau pull:   worker/HEAD = BBB, nếu pull fast-forward thành công
```

`AAA` và `BBB` chỉ là ký hiệu minh họa, không phải commit thật của dự án. Kiểm tra thực tế sau fetch:

```bash
git status -sb
git rev-parse HEAD
git rev-parse origin/feat/ml-pipeline
```

`git status -sb` so nhánh hiện tại với upstream đã cấu hình; `git rev-parse HEAD` in commit code local hiện tại; `git rev-parse origin/feat/ml-pipeline` in commit nhánh theo dõi remote vừa fetch. Hai SHA khác nhau nghĩa là hai mốc khác nhau; cần xem upstream và lịch sử trước khi kết luận chỉ là local bị chậm. Nếu đúng nhánh, đúng upstream và đủ điều kiện cập nhật, `git pull --ff-only` mới tiến code local. Nếu fetch lỗi mạng hoặc quyền, thông tin remote có thể vẫn cũ; không xem đó là bằng chứng đã đồng bộ.

## 2. Phát triển trên máy cá nhân

### 2.1. Xác định công việc và trạng thái repo

Trong terminal ở **máy phát triển**, vào thư mục clone:

```bash
cd /duong-dan/ClickFlow_Starter_Kit
git status
git branch --show-current
git log -1 --oneline
git remote -v
```

Thay đường dẫn bằng đường dẫn thực tế. `git status` cho biết file chưa commit; `branch` cho biết nhánh; `log` cho biết commit đang dùng; `remote -v` cho biết đích Git. Không đưa token hoặc thông tin đăng nhập trong remote vào log chia sẻ. Nếu có thay đổi của người khác, giữ nguyên và tìm hiểu trước khi sửa hoặc chuyển nhánh.

| Lệnh | Cách đọc kết quả và hành động |
|---|---|
| `cd ...` | Chuyển thư mục làm việc sang repo; nếu báo không tồn tại, sửa lại đường dẫn trước khi chạy Git. |
| `git status` | `working tree clean` là Git không báo thay đổi cần xử lý; nếu có file modified/untracked, đọc và xác định owner trước. |
| `git branch --show-current` | In tên nhánh đang mở; so với nhánh task đã thống nhất. |
| `git log -1 --oneline` | `-1` lấy commit mới nhất, `--oneline` hiển thị ngắn; ghi SHA cùng tên commit làm mốc. |
| `git remote -v` | Hiện địa chỉ remote fetch/push; kiểm tra đúng repo, không chia sẻ URL nếu chứa credential. |

Đọc hướng dẫn vai trò trong `docs/02_Infrastructure` đến `docs/05_Machine_Learning`, task liên quan, config và code tại điểm nối. Ghi đầu vào, đầu ra, owner và điều kiện nghiệm thu trước khi sửa. Nếu thay schema/bảng dùng chung, thống nhất leader và các owner; code, consumer, view, test, tài liệu và migration cần được xem cùng nhau.

### 2.2. Nhận thay đổi mới trước khi sửa

Chỉ khi đã xác nhận đúng nhánh và đã xử lý an toàn thay đổi chưa commit:

```bash
git fetch origin
git status -sb
git pull --ff-only
```

`fetch` tải thông tin commit mới; `status -sb` cho biết nhánh tracking và trạng thái ahead/behind; `pull --ff-only` chỉ tiến nhánh khi không cần merge. Nếu lỗi, dừng và đọc thông báo; không dùng `reset --hard` hoặc force-push để ép thành công. Nếu đang làm dở, thống nhất cách lưu công việc trước khi cập nhật.

Ví dụ `behind 2` nghĩa là nhánh local đang thiếu hai commit so với nhánh remote đã được fetch; `ahead 1` nghĩa là local có một commit chưa có ở nhánh tracking. Có cả hai nghĩa là hai nhánh đã tách lịch sử: `--ff-only` có thể từ chối, cần xem log và phối hợp với owner thay vì ép cập nhật.

Ví dụ cụ thể khi máy phát triển đang làm trên `feat/ml-pipeline`:

```bash
git branch --show-current
git fetch origin
git status -sb
git log --oneline --decorate -5
```

- Lệnh đầu phải cho biết bạn đang đứng trên nhánh dự định cập nhật. Nếu không, dừng và kiểm tra trước; không đổi nhánh khi chưa hiểu các file đang sửa.
- `git fetch origin` liên hệ GitHub để lấy thông tin mới, **chưa cập nhật code đang mở**.
- `git status -sb` in tóm tắt: `-s` là ngắn gọn, `-b` hiện nhánh/upstream. Phần so sánh chỉ tin cậy tới lần fetch vừa thực hiện.
- `git log --oneline --decorate -5` xem 5 commit gần nhất của nhánh local; `--decorate` hiện các nhãn nhánh liên quan nếu trỏ vào commit trong danh sách.

Nếu trạng thái an toàn và nhánh đang theo dõi đúng upstream, tiếp tục:

```bash
git pull --ff-only
git status -sb
git rev-parse HEAD
```

`git pull --ff-only` lấy thông tin mới rồi tiến nhánh local khi lịch sử cho phép, không tự tạo merge commit. `Already up to date` nghĩa là nhánh local đã ở cùng mức hoặc không có commit mới để tiến từ upstream tại thời điểm kiểm tra; vẫn cần so SHA với commit bàn giao. `git rev-parse HEAD` in SHA đầy đủ để ghi bằng chứng. Nếu báo `not possible to fast-forward`, dừng và nhờ owner kiểm tra nhánh đã tách; không tự reset.

### 2.3. Sửa code và chạy test local

Phát triển trong phạm vi owner. Xem chính xác thay đổi:

```bash
git status --short
git diff
git diff --check
```

`diff` cho thấy thay đổi ở file đã theo dõi; file mới phải mở và đọc riêng. `diff --check` phát hiện lỗi khoảng trắng, không xác minh logic. Test fixture theo tài liệu test của module và môi trường của bạn. Một bộ kiểm tra Python tham chiếu:

Trong `git status --short`, `M` biểu thị file đã sửa, `??` là file chưa được Git theo dõi; trạng thái bên trái/phải còn cho biết thay đổi đã stage hay chưa. `git diff` xem phần **chưa stage**; dùng `git diff --cached` để xem phần **đã stage**.

```bash
python -m unittest discover -s tests -v
```

Bộ này dùng fixture, không chứng minh Spark job hay cluster chạy đúng. Với Spark/Delta, chạy thêm integration test phù hợp trong môi trường **local cô lập** theo `tests/integration/README.md`. Ghi lệnh, kết quả thực, phiên bản và lỗi. Theo changelog hiện tại, test ML v1 `tests/integration/test_ml_local.py` có API cũ; cần TV4 xử lý, không báo toàn bộ test integration PASS khi chưa chạy hoặc khi test lỗi.

Giải thích lệnh: `python -m unittest` chạy công cụ test của Python; `discover` tìm test; `-s tests` chỉ thư mục bắt đầu tìm; `-v` in chi tiết. Cuối kết quả, `OK` cho biết **các test đã được tìm và chạy trong lần đó** thành công; `FAILED` hoặc lỗi import cần đọc chi tiết. Kiểm tra thêm số test được chạy để tránh hiểu nhầm khi không tìm được test.

### 2.4. Commit và push

Xem lại từng file, đặc biệt tránh đưa credential, dữ liệu lớn, log riêng tư hoặc file người khác vào commit. Stage **đúng những file đã review**, không mặc định `git add .`:

```bash
git add duong-dan/file-da-sua
git diff --cached
git status
git commit -m "Mo ta ngan gon thay doi"
git push origin TEN_NHANH
```

Thay tên file và nhánh bằng giá trị thực tế. `git diff --cached` cho thấy nội dung sẽ đi vào commit; `commit` lưu thay đổi tại máy phát triển; `push` gửi commit lên remote. Nếu push bị từ chối, đọc lỗi và đồng bộ với owner; không force-push. Sau push, ghi mã commit để bàn giao:

| Lệnh | Tác dụng |
|---|---|
| `git add duong-dan/file-da-sua` | Đưa trạng thái hiện tại của file cụ thể vào vùng chuẩn bị commit, gọi là staging area. Lặp lại cho các file cần thiết. |
| `git diff --cached` | Xem bản thay đổi sẽ được commit; nếu nội dung chưa đúng, xử lý trước khi commit. |
| `git commit -m "..."` | Tạo một commit **trên máy đang chạy lệnh** với thông điệp đã nhập. |
| `git push origin TEN_NHANH` | Gửi nhánh local có tên `TEN_NHANH` lên remote `origin`; chỉ chạy sau khi thay tên bằng nhánh thật. |

```bash
git rev-parse HEAD
git status -sb
```

`git rev-parse HEAD` in SHA đầy đủ của commit hiện tại. `git status -sb` tóm tắt nhánh và tình trạng so với upstream; ví dụ `ahead 1` sau push cần kiểm tra vì có thể commit chưa lên đúng nhánh đang theo dõi.

Ví dụ thao tác cho một tài liệu cụ thể trên nhánh `feat/ml-pipeline` sau khi đã review và test:

```bash
git add docs/06_Developer_Kit/QUY_TRINH_PHAT_TRIEN_VA_DONG_BO_PIPELINE.md
git diff --cached --stat
git diff --cached
git commit -m "Document ClickFlow development workflow"
git push origin feat/ml-pipeline
git rev-parse HEAD
```

`--stat` cho bản tóm tắt file/số dòng, còn `git diff --cached` cho nội dung đầy đủ; xem cả hai để phát hiện nhầm file. Sau commit, nội dung đã commit không còn ở staged diff; thay đổi mới sau commit cần commit tiếp nếu muốn đưa lên. Sau push, gửi SHA đầy đủ cho người vận hành worker để họ đối chiếu.

Đối chiếu commit trên GitHub/PR và thực hiện review theo quy trình nhóm. Pull trên worker chỉ nhận commit đã có trên nhánh remote mà worker theo dõi; thay đổi còn nằm ở máy cá nhân hoặc nhánh khác sẽ không tự xuất hiện.

## 3. Nhận code trên worker

Thao tác sau được minh họa trên **cf-worker3**, không tự coi đó là máy chạy mọi job. Đối với Airflow, driver trên host khác hoặc các clone khác, TV1/TV2 xác nhận nơi thực sự lấy code và cập nhật cùng commit theo quy trình nhóm.

```bash
source ~/clickflow_env.sh
cd ~/ClickFlow_Starter_Kit
hostname
git status -sb
git branch --show-current
git rev-parse HEAD
```

Nếu có file thay đổi chưa commit, dừng và hỏi owner trước khi cập nhật. Nếu đúng nhánh/tracking và working tree an toàn:

Ở đây `source ~/clickflow_env.sh` nạp biến môi trường cho **terminal hiện tại**, không cài Hadoop hay Spark; `hostname` xác nhận máy. Lệnh `cd ~/ClickFlow_Starter_Kit` vào clone ở thư mục home của tài khoản cluster, không liên quan đường dẫn clone trên máy cá nhân.

```bash
git fetch origin
git status -sb
git pull --ff-only
git rev-parse HEAD
git status --short
```

So sánh **toàn bộ commit SHA** với commit đã bàn giao từ máy phát triển. `git status --short` rỗng nghĩa là không có thay đổi được Git báo trong clone đó; không chứng minh file bị Git ignore hoặc môi trường giống nhau. Nếu khác SHA, kiểm tra đúng remote/nhánh và quá trình review/merge, không chạy schema/job mới dựa trên giả định đã cập nhật.

Trong lần này, `git fetch origin` lấy thông tin mới từ GitHub về clone worker; `git pull --ff-only` cập nhật nhánh worker từ nhánh upstream nếu có thể fast-forward. `git rev-parse HEAD` là bằng chứng để so commit sau pull, còn `git status --short` cho thấy thay đổi chưa commit. Pull không kiểm tra hoặc cập nhật các clone khác.

### 3.1. Ví dụ đầy đủ: lấy nhánh `feat/ml-pipeline` trên cf-worker3

**Điều kiện:** commit đã được push lên đúng nhánh mà nhóm cho phép deploy, worker đang ở đúng nhánh, không có thay đổi local chưa được xử lý và đã xác định thời điểm cập nhật phù hợp với job đang chạy. Từng dòng sau chạy ở **shell worker**:

```bash
cd ~/ClickFlow_Starter_Kit
hostname
git status -sb
git branch --show-current
git remote -v
```

Đọc lần lượt: `hostname` phải là máy bạn muốn cập nhật; `status -sb` cho biết thay đổi và upstream; `branch --show-current` phải hiện `feat/ml-pipeline` cho ví dụ này; `remote -v` phải trỏ tới repository nhóm. Nếu không khớp thì dừng. Không dán credential nếu URL remote có chứa thông tin nhạy cảm.

```bash
git fetch origin
git status -sb
git log --oneline --decorate -5
```

Lúc này remote tracking đã mới hơn nhưng **file chạy trên worker chưa được pull chỉ bằng fetch**. Nếu thấy `behind` và không có xung đột công việc, chạy:

```bash
git pull --ff-only
git rev-parse HEAD
git status -sb
```

So SHA sau `pull` với SHA mà người phát triển đã bàn giao. Nếu nhóm merge vào nhánh khác, SHA cuối có thể là merge commit; đối chiếu theo quy trình release/PR của nhóm, không tự khẳng định hai commit khác nhau là cùng nội dung. `working tree clean`/không có dòng file thay đổi giúp xác nhận trạng thái Git, nhưng chưa xác nhận cluster hay dữ liệu.

### 3.2. Các tình huống Git thường gặp

| Hiện tượng | Có nghĩa gì? | Làm tiếp |
|---|---|---|
| `git: command not found` | Máy không tìm thấy Git trong `PATH`. | Báo TV1; xác định môi trường trước khi cài. |
| `not a git repository` | Bạn đang ở ngoài clone, hoặc thư mục Git không truy cập được. | Kiểm tra `pwd`, vào đúng thư mục dự án. |
| `Permission denied` / lỗi xác thực khi fetch hoặc push | Không thể truy cập remote bằng quyền/cơ chế hiện tại. | Kiểm tra quyền và đăng nhập theo quy trình nhóm; không gửi token vào chat. |
| `Your local changes ... would be overwritten` | Pull có thể ghi đè thay đổi chưa lưu trong clone. | Dừng, xem `git status` và thống nhất cách lưu với owner. |
| `not possible to fast-forward` | Lịch sử nhánh không thể cập nhật kiểu fast-forward. | Ghi trạng thái và liên hệ owner; không dùng `reset --hard` hoặc force-push. |
| `Already up to date` nhưng thiếu code mong đợi | Có thể đang pull nhầm nhánh/upstream, commit chưa push/merge, hoặc SHA bàn giao sai. | Kiểm tra `git status -sb`, `git remote -v`, SHA bàn giao và PR. |
| `no tracking information` | Nhánh hiện tại chưa cấu hình upstream. | Xác minh nhánh và remote với owner trước khi cấu hình; không đoán nhánh. |
| Pull xong nhưng app cũ vẫn chạy | Application đã được submit trước đó và có thể tiếp tục dùng driver/môi trường cũ. | Kiểm tra với owner và log/app ID; không mặc định app tự cập nhật. |

**Điểm cần nhớ:** push/pull chỉ chuyển mã nguồn. Nó không đổi bảng Delta, cập nhật view, deploy DAG, cài thư viện hay thay đổi Spark application đã được submit. Với `deploy_mode: client`, driver và file code/config lúc submit cần được xác nhận; không mặc định pull làm job đang chạy nhận code mới.

## 4. Kiểm tra cluster trước khi chạy

Tại shell worker đã được chọn làm nơi submit:

```bash
source ~/clickflow_env.sh
cd ~/ClickFlow_Starter_Kit
java -version
hadoop version
spark-submit --version
python3 --version
/opt/bigdata/venv/bin/python --version
/opt/bigdata/venv/bin/python -c 'import yaml; print("PyYAML:", yaml.__version__)'
```

So sánh với `configs/cluster.yaml` đang checkout và yêu cầu của TV1. Bản ghi trước đây trên cf-worker3 cho thấy `python3` 3.14 và venv 3.11; `scripts/submit.sh` gọi `python3`, còn `scripts/submit.py` kiểm tra major.minor của driver và Python cấu hình executor phải khớp. TV1 cần xác minh venv và thư viện trên từng máy có thể chạy executor. Không tự hạ phiên bản/cài package trên cluster.

| Lệnh | Dùng để biết gì? |
|---|---|
| `java -version` | Phiên bản Java trong môi trường shell hiện tại; cần phù hợp với Spark/Hadoop đang dùng. |
| `hadoop version` | Kiểm tra shell tìm thấy Hadoop và xem phiên bản client, không chứng minh HDFS khỏe. |
| `spark-submit --version` | Kiểm tra Spark client và phiên bản; không chứng minh job YARN thành công. |
| `python3 --version` | Phiên bản Python mặc định mà `python3` trỏ đến trên máy đang gõ lệnh. |
| `/opt/bigdata/venv/bin/python --version` | Phiên bản Python tại đường dẫn venv được cấu hình; cần kiểm tra riêng trên các executor. |
| `.../python -c 'import yaml; ...'` | `-c` chạy đoạn Python ngắn; `import yaml` kiểm tra PyYAML có trong chính venv đó, rồi in phiên bản. Lỗi import nghĩa là chưa xác minh được thư viện trong venv. |

```bash
hdfs dfsadmin -report
yarn node -list -all
yarn application -list -appStates RUNNING,ACCEPTED
```

HDFS report cho biết capacity, replica thiếu, block mất/hỏng; YARN cho biết NodeManager và ứng dụng. Báo TV1 khi có bất thường: phiên trước có 210 under-replicated blocks và 0 missing/corrupt, nhưng đây chỉ là số liệu lịch sử. Xác định owner, input/output và lịch Airflow của mọi job liên quan; danh sách YARN một mình không chứng minh không còn writer. Không chạy hai writer đồng thời lên cùng bảng.

| Lệnh | Cách dùng kết quả |
|---|---|
| `hdfs dfsadmin -report` | Đọc `Live datanodes`, `DFS Remaining`, block thiếu replica, mất và hỏng. Có `Under replicated` thì báo TV1; 0 missing không xóa bỏ rủi ro thiếu bản sao. |
| `yarn node -list -all` | Liệt kê NodeManager và trạng thái; `RUNNING` cho thấy node báo hoạt động với YARN, không chứng minh job xử lý đúng. |
| `yarn application -list -appStates RUNNING,ACCEPTED` | Liệt kê application đang chạy hoặc chờ; ghi ID/tên và đối chiếu owner. Không liệt kê các application đã kết thúc. |

Với application cụ thể, thay ID bằng ID thực tế:

```bash
yarn application -status APPLICATION_ID
```

`RUNNING` chưa có kết quả cuối; `FINISHED` cần kiểm tra thêm `Final-State` và log. Dùng Spark UI/Airflow task log theo owner; sau khi log aggregation sẵn sàng có thể dùng `yarn logs -applicationId APPLICATION_ID`. Xem log trước khi chia sẻ vì có thể có thông tin nhạy cảm. Không tự kill job dựa vào phần trăm progress.

`yarn application -status ...` hỏi ResourceManager thông tin của **một** application: `State` là trạng thái hiện tại, `Final-State` là kết quả cuối, `Diagnostics` là chẩn đoán nếu có. `yarn logs -applicationId ...` đọc log do YARN quản lý; log có thể chưa được tổng hợp khi ứng dụng đang chạy. Cả hai là lệnh kiểm tra, không phải lệnh dừng job.

## 5. Kiểm tra dữ liệu theo thứ tự pipeline

### 5.1. Mở Beeline một lần

Trong shell:

```bash
beeline -u 'jdbc:hive2://cf-master:10000/default' -n clickflow
```

Beeline gửi SQL tới Spark Thrift Server; tại dấu nhắc `0: jdbc:...>` nhập từng câu SQL, kết thúc bằng `;`. Không gõ lại dấu nhắc. Nếu `No current connection`, thoát bằng `!quit`, kiểm tra dịch vụ với TV1 rồi kết nối lại.

Trong lệnh kết nối, `beeline` là chương trình SQL client; `-u` nhận URL JDBC tới Thrift Server, `default` là database ban đầu; `-n clickflow` là tên người dùng. Khi xuất hiện dấu nhắc Beeline, gõ SQL bên dưới, **không gõ SQL trực tiếp tại dấu nhắc Bash**. SQL có thể viết nhiều dòng và chỉ thực thi khi kết thúc bằng dấu `;`.

```sql
SHOW DATABASES;
SHOW TABLES IN bronze;
SHOW TABLES IN silver;
SHOW TABLES IN gold;
```

Danh sách chỉ xác nhận catalog thấy tên, không chứng minh bảng có dữ liệu hay schema đúng. Xem schema và location trước khi viết SQL phụ thuộc cột:

`SHOW DATABASES` liệt kê database/namespace mà kết nối nhìn thấy. `SHOW TABLES IN bronze`, tương tự cho `silver` và `gold`, liệt kê bảng/view đã đăng ký trong từng namespace. Nếu thiếu tên, kiểm tra kết nối và catalog với TV1 trước khi kết luận bảng chưa tồn tại.

```sql
DESCRIBE bronze.events;
DESCRIBE bronze.ingestion_manifest;
DESCRIBE silver.fact_events;
DESCRIBE silver.source_progress;
DESCRIBE silver.fact_sessions;
DESCRIBE gold.purchase_features;
DESCRIBE EXTENDED gold.purchase_features;
```

`DESCRIBE database.ten_bang` hiển thị tên và kiểu cột để viết SQL đúng với schema thực tế. `DESCRIBE EXTENDED` bổ sung metadata như loại bảng và location tùy phiên bản. Ví dụ `gold.purchase_features` gồm namespace `gold` và tên bảng `purchase_features`. So kết quả với code ở đúng commit, không tự suy ra cấu trúc bảng từ tên thư mục HDFS.

### 5.2. Đọc theo từng điểm bàn giao

Sau khi xác nhận cột thực tế, đọc mẫu theo thứ tự. Mỗi `LIMIT` chỉ là mẫu, không chứng minh toàn bảng đúng:

```sql
SELECT * FROM bronze.ingestion_manifest LIMIT 5;
SELECT * FROM bronze.events LIMIT 5;
SELECT * FROM silver.fact_events LIMIT 5;
SELECT * FROM silver.source_progress LIMIT 10;
SELECT * FROM silver.fact_sessions LIMIT 5;
SELECT * FROM silver.fact_session_products LIMIT 5;
SELECT * FROM gold.publish_state LIMIT 10;
SELECT * FROM gold.purchase_features LIMIT 5;
SELECT * FROM gold.purchase_predictions LIMIT 5;
```

Mỗi câu có cùng cấu trúc: `SELECT *` chọn tất cả cột; `FROM ...` chọn bảng; `LIMIT 5` chỉ trả tối đa năm dòng, không cam kết thứ tự và không chứng minh chỉ có năm dòng. `LIMIT 10` tương tự với mười dòng. Ý nghĩa từng bảng:

| Bảng được đọc | Câu hỏi cần trả lời |
|---|---|
| `bronze.ingestion_manifest` | Có batch/nguồn nào được ghi nhận và trạng thái thực tế là gì? Xem tên cột bằng `DESCRIBE`. |
| `bronze.events` | Bronze đã có mẫu event chưa, source và thông tin định danh ra sao? |
| `silver.fact_events` | Các event sau làm sạch có mặt chưa, các trường nối với bước sau là gì? |
| `silver.source_progress` | Với từng source được ghi nhận, coverage bắt đầu và hoàn thành tới thời điểm nào? |
| `silver.fact_sessions` | Có phiên nào, thuộc source nào, trạng thái finalized/censored ra sao? Một dòng không đại diện mọi phiên. |
| `silver.fact_session_products` | Có dữ liệu liên hệ phiên–sản phẩm để TV3 kiểm tra không? |
| `gold.publish_state` | Có bản ghi trạng thái publish không? Rỗng cần kiểm tra luồng publish, không tự kết luận nguyên nhân. |
| `gold.purchase_features` | Có feature đã ghi chưa? So schema và policy với job/model trước khi dùng. |
| `gold.purchase_predictions` | Có dự đoán được ghi không? Còn cần kiểm tra model và view công bố. |

- **TV2:** đối chiếu source, batch, trạng thái manifest và dữ liệu Bronze/Silver; `source_progress` phản ánh coverage được ghi nhận, không tự chứng minh toàn bộ nguồn đã nạp.
- **TV3:** đối chiếu phiên/sản phẩm theo source và coverage, snapshot Gold và `publish_state`; bảng tồn tại hoặc có vài dòng không chứng minh đã publish đúng.
- **TV4:** kiểm tra schema EPP, policy, feature hiện hành, model và prediction; bảng feature rỗng không tự xác định nguyên nhân. Không dùng dữ liệu sau cutoff làm feature.

Sau khi owner thống nhất thời điểm và tài nguyên, đối soát count, key trùng, DQ, retry, late data và ordered funnel theo batch/source bằng test tương ứng. `COUNT`, join và `GROUP BY` có thể quét dữ liệu lớn; `LIMIT` sau tổng hợp không đảm bảo rẻ. Các query chạy khi writer hoạt động có thể thấy những thời điểm khác nhau, không phải snapshot chung nhiều bảng. Xem thêm [hướng dẫn kiểm tra cluster](HUONG_DAN_KIEM_TRA_PIPELINE_CLUSTER.md), nhưng đối chiếu lại schema vì file đó ghi mốc commit cũ.

Thoát Beeline:

```text
!quit
```

`!quit` là lệnh của Beeline để đóng kết nối và trở về shell; đây không phải câu SQL.

## 6. Chạy job: chỉ sau khi qua các cổng kiểm tra

1. Owner xác định entrypoint, source, batch ID và ảnh hưởng từ code đúng commit; đọc help/code của job. Kiểm tra job trước đã kết thúc, không có writer hoặc scheduler xung đột.
2. Kiểm tra dependency đầu vào, schema thực tế và quyền; thống nhất dữ liệu/sandbox và cách rollback. Chạy fixture local trước; cluster sandbox trước khi chạy dữ liệu dùng chung.
3. TV1 xác nhận host submit, Python, `HADOOP_CONF_DIR` hoặc `YARN_CONF_DIR`, `CLICKFLOW_DRIVER_HOST`, phiên bản JAR và tài nguyên. Không in toàn bộ biến môi trường vì có thể chứa secret.
4. `scripts/submit.py` yêu cầu mode, đường dẫn job trong repo và batch ID. Mẫu **cú pháp**, không chạy nguyên placeholder:

```bash
/opt/bigdata/venv/bin/python scripts/submit.py cluster DUONG_DAN_JOB.py --batch-id BATCH_ID
```

Batch ID dùng ký tự chữ, số, `_`, `-`; retry cùng batch theo quy tắc idempotency của job, không tự tạo ID mới để che lỗi. Wrapper chỉ truyền `--config` và `--batch-id` tới job, không tự truyền các flag tùy chọn. Mỗi job có thể có yêu cầu khác; xác minh trước khi submit. Chạy trong client mode: giữ phiên driver theo quy trình vận hành được owner xác nhận.

Trong mẫu, `/opt/bigdata/venv/bin/python` chọn Python chạy driver/wrapper; `scripts/submit.py` đọc config và gọi `spark-submit`; `cluster` chọn `configs/cluster.yaml`; `DUONG_DAN_JOB.py` là entrypoint thực tế nằm trong repo; `--batch-id BATCH_ID` gắn ID cho lần xử lý. Đây là **lệnh có thể ghi dữ liệu**, nên chỉ thay placeholder và chạy sau khi đã đạt các điều kiện ở trên; không phải lệnh kiểm tra an toàn chung.

5. Lưu commit, config, application ID, batch/source, giờ UTC, exit code và log. Đối chiếu dữ liệu đầu ra; exit code 0 hoặc YARN `SUCCEEDED` chưa đủ để kết luận toàn flow đúng.
6. Chỉ nối/bật DAG khi từng job và điểm bàn giao đã được kiểm thử theo thứ tự, bao gồm no-op, retry, late data và lỗi trước publish. Kiểm tra task log và không coi `max_active_runs` của một DAG là khóa cho tất cả writer ngoài DAG.

## 7. Riêng migration EPP của TV4

Leader đã duyệt **hướng** chuyển bảng dùng chung theo thông tin trong phiên làm việc; đó không phải bằng chứng backup, sandbox hay quyền thực hiện mọi lệnh phá hủy. Theo [kế hoạch migration EPP](../../machine_learning/docs/EPP_FEATURE_MIGRATION.md):

1. TV1–TV4 xác định và dừng theo quy trình toàn bộ writer/consumer liên quan; xác minh Silver ổn định và đầy đủ. Job historical từng được báo còn `RUNNING`: kiểm tra lại trạng thái thực trước khi lập cửa sổ cutover.
2. Ghi schema/location/history, view, dependency và số liệu cũ tại thời điểm freeze. Xác minh lại: kết quả feature rỗng trước đây không đảm bảo hiện vẫn rỗng.
3. TV1 tạo backup độc lập tại đích được duyệt, xác minh đọc lại và diễn tập khôi phục tại namespace riêng. Lưu metadata và định nghĩa view; cùng một HDFS không bảo vệ khỏi sự cố toàn HDFS.
4. Kiểm thử EPP trong local rồi cluster sandbox: schema, retry, invalidation, cutoff/no-leakage, freshness của prediction và rollback. Cập nhật consumer và view theo kế hoạch.
5. Chốt riêng thao tác cutover/rollback với owner và phê duyệt cần thiết. Không tự drop/replace bảng, xóa Delta log, checkpoint hoặc dữ liệu. `CREATE TABLE/VIEW IF NOT EXISTS` không migrate bảng/view đã tồn tại.

Code mới mặc định policy `epp_v4_cosmetics_t05` với 14 feature; metadata là các cột bổ sung, không phải feature model. Writer yêu cầu snapshot đầy đủ, ổn định của source/policy và một writer; `--stable-full-snapshot` hoặc biến xác nhận tương ứng chỉ là lời xác nhận của operator, không tự kiểm tra điều kiện. Không bật xác nhận đó khi chưa có bằng chứng. Không chạy job feature vào bảng cũ chỉ vì đã pull code.

## 8. Mẫu ghi bằng chứng và bàn giao

```text
Task / owner:
Máy, thời điểm UTC:
Nhánh và commit đầy đủ:
Config, job/entrypoint, application ID, batch ID, source:
Đầu vào và version/snapshot liên quan:
Lệnh đã chạy và kết quả thực tế:
Đầu ra: bảng/location, schema, số liệu và cách đối chiếu:
Test local / cluster / chưa kiểm chứng:
Writer hoặc DAG đang chạy, blocker và rủi ro:
Người nhận bàn giao và bước tiếp theo:
```

Không ghi secrets hoặc dữ liệu cá nhân vào bằng chứng. Mỗi owner xác nhận phần của mình; khi có khác biệt giữa code và bảng thật, ghi rõ cả hai cùng commit/schema thực tế rồi xử lý dependency trước khi chạy tiếp.
