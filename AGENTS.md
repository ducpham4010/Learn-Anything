# Hướng dẫn agent cho Learn-Anything

## Mục tiêu và phạm vi

Learn-Anything là repo học Data Engineering và DevOps qua tài liệu kỹ thuật, code mẫu và lab có thể chạy lại. Viết hướng dẫn bằng tiếng Việt, giữ nguyên thuật ngữ của công nghệ, tên API, tham số cấu hình và thông báo lỗi để người học có thể tìm lại trong tài liệu chính thức.

- Tổ chức theo công nghệ. Thêm khóa học hoặc chủ đề mới dưới thư mục tương ứng và cập nhật liên kết ở [mục lục repo](README.md).
- [`flink/`](flink/README.md) là khóa Flink Java nhanh. [`flink-advanced/`](flink-advanced/README.md) là khóa nâng cao, mỗi bài có một thí nghiệm riêng. Khi được yêu cầu mở rộng một khóa, làm việc trong phạm vi khóa đó.
- Với Flink, dùng Java cho ví dụ thực hành. Có thể liên hệ ngắn với Python hoặc SQL khi điều đó giúp giải thích kiểu dữ liệu, trạng thái hay cách xử lý luồng.

## Viết bài học

Mỗi bài cần đủ thông tin để người học đọc code, tự chạy và giải thích được kết quả.

1. Mở đầu bằng một bài toán cụ thể, dữ liệu đầu vào và điều người học cần quan sát. Định nghĩa khái niệm bằng cách giải thích nó hoạt động ở đâu, do cấu hình nào quyết định và ảnh hưởng tới hành vi nào.
2. Vẽ sơ đồ Mermaid khi bài có luồng dữ liệu, quan hệ giữa thành phần, phân nhánh, triển khai hoặc thứ tự sự kiện. Dùng nhãn tương ứng với code và dịch vụ trong lab. Với khóa có nhiều bài liên quan, dùng `ARCHITECTURE.md` để nối tổng thể các thành phần, cấu hình và điểm quan sát. [Kiến trúc lab Flink](flink-advanced/ARCHITECTURE.md)
3. Chỉ đến file, class, phương thức hoặc tham số liên quan. Lần theo ít nhất một record mẫu trước và sau bước xử lý. Nêu rõ service thực thi bước đó và nơi xem kết quả.
4. Cung cấp lệnh theo thứ tự từ thư mục cần đứng, điều kiện sẵn sàng, dữ liệu mẫu, cách chạy và cách dừng lab. Ghi rõ các lệnh reset sẽ xóa dữ liệu gì nếu bài cần reset.
5. Nêu kết quả dự kiến, cách xác nhận qua log, UI, REST, metric hoặc topic, và tín hiệu đáng xem khi ra kết quả khác. Với hành vi phụ thuộc phiên bản, dẫn tài liệu chính thức khớp với phiên bản dùng trong bài.

## Thiết kế lab nâng cao

- Mỗi bài tập trung vào một câu hỏi kỹ thuật hoặc nhóm khái niệm gắn liền. Cung cấp `README.md` và `compose.yaml` riêng để khởi động bài từ thư mục của nó. Tái sử dụng image, build configuration hoặc dịch vụ dùng chung khi phù hợp.
- Dùng input nhỏ, dễ lần theo. Với phép so sánh, giữ input và workload cố định, đổi từng tham số rồi quan sát tác động. Ghi rõ điều kiện tái hiện lỗi và cách quay về một lần chạy thành công.
- Ví dụ bài slot và parallelism cần chỉ rõ cách cấu hình slot trên mỗi TaskManager, làm job thiếu slot để đọc lỗi scheduler, rồi cấp đủ slot để đo ảnh hưởng của parallelism với cùng workload. [Lab slot và parallelism](flink-advanced/03-slots-parallelism/README.md)
- Dùng các phiên bản đã ghim trong code và Compose của khóa. Giữ tham số chạy, tên service, cổng, dữ liệu mẫu và output dự kiến nhất quán giữa README và code. Dùng dữ liệu giả và cấu hình mẫu cho các lab.

## Kiểm chứng và bàn giao

- AI tự mình kiểm tra lại lệnh, docker trước khi bàn giao, AI có quyền chạy docker, docker compose trên máy này mà không cần hỏi user.
- Đọc README, cấu hình và code liên quan trước khi sửa. Với bài mới, bảo đảm người học mở được bài từ mục lục của khóa.
- Với thay đổi tài liệu, kiểm tra liên kết, khối lệnh và cú pháp Mermaid. Với thay đổi code hoặc Compose, build và chạy các kịch bản chính khi môi trường hỗ trợ. Dùng `docker compose config` để kiểm tra cấu hình đã resolve.
- Phân biệt số liệu chạy thực tế, giá trị tính theo lý thuyết và output minh họa. Khi chưa chạy được một bước, báo rõ bước đó và phần đã kiểm tra.
- Giữ thay đổi trong phạm vi yêu cầu. Khi cập nhật trên GitHub, liên kết đến file hoặc thư mục đã cập nhật và tóm tắt các kiểm tra có liên quan.
- AI có quyền commit và push lên nhánh master, làm xong 1 khóa cần push lên luôn để người dùng có thể truy cập được ở bất cứ đâu.
