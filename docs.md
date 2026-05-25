# Phân tích chọn đề tài Big Data (MapReduce trên Hadoop)

## 1) Phạm vi và tiêu chí đánh giá
Tài liệu này phân tích 2 đề tài bạn đang cân nhắc:
- Báo cáo 6: Các thuật toán join và thực thi Reduce-side Join.
- Báo cáo 8: Thuật toán Dijkstra tìm đường đi ngắn nhất.

Tiêu chí ưu tiên theo yêu cầu của bạn:
- Dễ cài đặt trên Hadoop MapReduce.
- Dễ demo và giải thích trong báo cáo.
- Có đủ chiều sâu để so sánh giữa song song truyền thống và MapReduce.

Mức độ phân tích độ phức tạp: trung bình (Big-O + theo pha Map/Shuffle/Reduce).

---

## 2) Tóm tắt nhanh để ra quyết định
Nếu ưu tiên **dễ cài đặt, demo và báo cáo**, nên chọn **Báo cáo 6 (Reduce-side Join)**.

Lý do chính:
- Mô hình MapReduce rất phù hợp cho bài toán join lớn.
- Cài đặt 1 job (hoặc vài biến thể) là đủ để trình bày rõ ràng.
- Dễ tạo dữ liệu mẫu, dễ chứng minh kết quả đúng.
- So sánh hiệu năng giữa các kiểu join trong MapReduce khá trực quan.

Trong khi đó, Dijkstra trên MapReduce thường phải chạy lặp nhiều job, chi phí I/O + shuffle cao, demo dễ chậm và code khó hơn.

---

## 3) Phân tích đề tài 6: Join và Reduce-side Join

### 3.1. Ý tưởng thuật toán
Với 2 bảng lớn R và S, mục tiêu là join theo khóa k.
- Map: đọc từng bản ghi, phát ra cặp `(k, (tag, payload))` với `tag` để phân biệt nguồn (R hay S).
- Shuffle/Sort: gom toàn bộ bản ghi cùng khóa k về một reducer.
- Reduce: tách thành 2 nhóm (từ R và S), tạo tích Descartes cục bộ để phát ra các cặp join hợp lệ.

### 3.2. Độ phức tạp (mức trung bình)
Giả sử:
- `|R| = n`, `|S| = m`.
- `g_k` là số bản ghi có khóa k sau khi gom nhóm.

Chi phí theo pha:
- Map: `O(n + m)` (đọc và emit).
- Shuffle/Sort: xấp xỉ `O((n+m) log (n+m))` cho sort toàn cục phân tán (thực tế phụ thuộc số partition, spill, compression).
- Reduce: phụ thuộc phân bố khóa. Với mỗi khóa k, chi phí join cục bộ là `O(|R_k| * |S_k|)`.
  Tổng reduce: `O(Σ_k |R_k|*|S_k|)`.

Nhận xét quan trọng:
- Khi dữ liệu lệch khóa (skew), reducer chứa khóa "nóng" trở thành nút thắt.
- Dung lượng dữ liệu qua mạng lớn vì cả 2 bảng đều đi qua shuffle.

### 3.3. Ưu điểm
- Cài đặt chuẩn MapReduce, dễ bảo vệ về mặt kiến trúc.
- Là nền tảng để mở rộng sang các join khác (map-side join, semi-join, skew join).
- Demo trực quan: số lượng cặp kết quả, thời gian theo kích thước dữ liệu.
- Dễ nêu bài học thực tế về tối ưu partitioner/combiners/custom grouping.

### 3.4. Nhược điểm
- Network I/O cao (phải shuffle cả hai tập dữ liệu).
- Nhạy với skew khóa.
- Nếu join nhiều bảng hoặc nhiều điều kiện, code và pipeline tăng nhanh.

### 3.5. So sánh: Song song truyền thống vs MapReduce (cho Join)
| Tiêu chí | Song song truyền thống (MPI/OpenMP/Shared-Nothing tùy biến) | MapReduce trên Hadoop |
|---|---|---|
| Mô hình lập trình | Linh hoạt, tối ưu sâu theo thuật toán | Đơn giản hơn theo mẫu Map-Shuffle-Reduce |
| Chi phí truyền dữ liệu | Có thể tối ưu thủ công tốt | Shuffle mặc định, chi phí mạng lớn |
| Khả năng chịu lỗi | Thường tự xử lý nhiều | Hadoop hỗ trợ chịu lỗi tốt |
| Độ phức tạp triển khai | Cao hơn | Thấp hơn cho bài toán join cơ bản |
| Phù hợp dữ liệu rất lớn | Có, nhưng cần nhiều công sức hệ thống | Rất phù hợp theo triết lý batch |

Kết luận nhỏ cho đề tài 6:
- Nếu mục tiêu là **bài báo cáo chắc tay, dễ demo**, đây là lựa chọn an toàn và hiệu quả.

---

## 4) Phân tích đề tài 8: Dijkstra tìm đường đi ngắn nhất

### 4.1. Ý tưởng khi đưa vào MapReduce
Dijkstra chuẩn là thuật toán tham lam, thường cần cấu trúc ưu tiên toàn cục (priority queue).
Trong MapReduce, cách làm phổ biến là mô phỏng theo vòng lặp:
- Mỗi vòng lặp là một (hoặc nhiều) job MapReduce.
- Map phát tán khoảng cách tạm thời từ các đỉnh đã biết tốt nhất.
- Reduce lấy min khoảng cách cho từng đỉnh và cập nhật trạng thái.
- Lặp cho đến khi hội tụ (không còn cập nhật), hoặc đạt số vòng tối đa.

Lưu ý:
- Đây không còn là lợi thế tự nhiên của MapReduce do phụ thuộc lặp và đồng bộ giữa các vòng.

### 4.2. Độ phức tạp (mức trung bình)
Với đồ thị `G=(V,E)`:
- Dijkstra tuần tự với heap: `O((|V|+|E|) log |V|)`.

Với MapReduce dạng lặp:
- Mỗi vòng: quét dữ liệu cạnh + trạng thái đỉnh, phát sinh shuffle theo đỉnh đích.
- Nếu cần `T` vòng lặp (thường liên quan đường kính đồ thị hoặc số mức lan truyền), tổng chi phí xấp xỉ:
  - Map/Reduce tính toán: khoảng `O(T*(|V|+|E|))` ở mức quét dữ liệu.
  - Shuffle/Sort: cộng thêm chi phí sort mạng mỗi vòng, thường là phần tốn nhất trong thực tế.

Nhận xét:
- Tăng mạnh I/O đĩa và mạng do ghi/đọc trung gian sau mỗi vòng.
- Đồ thị lớn, thưa/dày khác nhau sẽ ảnh hưởng rõ đến số vòng và thời gian.

### 4.3. Ưu điểm
- Chủ đề học thuật hấp dẫn, thể hiện tư duy chuyển đổi thuật toán tuần tự sang phân tán.
- Báo cáo có chiều sâu cao khi phân tích giới hạn của MapReduce với thuật toán lặp.
- Dễ liên hệ với các framework phù hợp hơn cho đồ thị (Giraph, GraphX, Pregel model).

### 4.4. Nhược điểm
- Cài đặt và debug khó hơn Join.
- Demo dễ lâu do phải chạy nhiều vòng job.
- Hiệu năng trong MapReduce thường không đẹp bằng kỳ vọng do overhead lặp.
- Dễ phát sinh lỗi logic hội tụ/trạng thái nếu dữ liệu chưa chuẩn.

### 4.5. So sánh: Song song truyền thống vs MapReduce (cho Dijkstra)
| Tiêu chí | Song song truyền thống (BSP/MPI/Graph frameworks) | MapReduce trên Hadoop |
|---|---|---|
| Mức phù hợp thuật toán | Cao hơn cho bài toán đồ thị lặp | Thấp hơn do phải mô phỏng vòng lặp qua nhiều job |
| Hiệu năng | Thường tốt hơn đáng kể | Bị overhead I/O + shuffle qua từng vòng |
| Độ phức tạp cài đặt | Trung bình đến cao | Cao nếu làm đúng và tối ưu |
| Demo trên lớp | Có thể khó, nhưng nếu có framework đồ thị thì ổn | Dễ gặp runtime dài, khó trình diễn nhanh |
| Giá trị học thuật | Cao | Cao (theo hướng phân tích hạn chế MapReduce) |

Kết luận nhỏ cho đề tài 8:
- Hợp nếu nhóm muốn **độ khó và chiều sâu học thuật cao**, chấp nhận tốn thời gian cài đặt/demo.

---

## 5) So sánh trực tiếp 2 đề tài
| Tiêu chí | Đề tài 6: Reduce-side Join | Đề tài 8: Dijkstra trên MapReduce |
|---|---|---|
| Độ khó cài đặt | Thấp đến trung bình | Trung bình đến cao |
| Rủi ro khi demo | Thấp | Cao hơn |
| Mức trực quan kết quả | Cao | Trung bình |
| Độ "đẹp" hiệu năng trên Hadoop | Khá tốt nếu dữ liệu hợp lý | Thường kém do lặp nhiều job |
| Chiều sâu học thuật | Trung bình đến khá | Khá đến cao |
| Phù hợp tiêu chí của bạn | Rất phù hợp | Phù hợp một phần |

---

## 6) Đề xuất chọn đề tài
Theo tiêu chí bạn đặt ra (dễ cài đặt, dễ demo, dễ làm báo cáo):
- **Nên chọn: Báo cáo 6 - Join và Reduce-side Join.**

Gợi ý hướng triển khai báo cáo để đạt điểm tốt:
- Cài Reduce-side Join chuẩn trước.
- Thêm 1 phần so sánh nhỏ với map-side join (khi một bảng nhỏ) để tăng chiều sâu.
- Đo thời gian theo 3 kích thước dữ liệu và 2 trường hợp phân bố khóa (đều/skew).
- Trình bày rõ bottleneck ở shuffle và cách giảm thiểu (partition hợp lý, nén dữ liệu trung gian, xử lý skew).

---

## 7) Đề cương demo ngắn (tham khảo)
- Bộ dữ liệu:
  - Bảng người dùng (R), bảng giao dịch (S), join theo user_id.
- Kịch bản chạy:
  - Chạy tuần tự/single-machine (nếu có) để lấy mốc baseline.
  - Chạy Hadoop MapReduce Reduce-side Join.
- Chỉ số so sánh:
  - Tổng thời gian chạy.
  - Thời gian từng phase (map/shuffle/reduce nếu log cho phép).
  - Tỉ lệ tăng tốc hoặc suy giảm theo dữ liệu.

---

## 8) Kết luận cuối
- Đề tài 8 mạnh về chiều sâu thuật toán nhưng khó demo nhanh trên Hadoop MapReduce.
- Đề tài 6 cân bằng tốt giữa tính thực tiễn, độ dễ triển khai và khả năng trình bày.
- Với mục tiêu hiện tại của bạn, chọn **đề tài 6** là phương án tối ưu.
