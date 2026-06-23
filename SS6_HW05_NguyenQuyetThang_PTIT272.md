# IT212_SS6_HW05 - Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng

// Mô tả ý đồ thiết kế quy trình 3 bước

Trong bài này, em thiết kế quy trình dùng AI gồm 3 bước để xây dựng kiến trúc xử lý sự kiện sau khi đơn hàng hoàn tất trong hệ thống SpeedyCart.

Bước 1 dùng AI để tư vấn và so sánh giữa Kafka và RabbitMQ. Mục tiêu là không chọn công nghệ theo cảm tính mà đánh giá theo hiệu năng, khả năng mở rộng và độ tin cậy.

Bước 2 dùng AI để phân tích tình huống lỗi thực tế: Email Service bị sập trong 3 tiếng. Khi service hoạt động trở lại, hệ thống phải đảm bảo message không bị mất và không gửi trùng email cho cùng một đơn hàng. Vì vậy, cần thiết kế Idempotency bằng Redis.

Bước 3 dùng AI sinh mã nguồn Java Spring Boot cho Kafka Consumer. Code cần dùng `@KafkaListener`, kiểm tra Redis idempotency key trước khi gửi email, xử lý retry khi Mail Server lỗi và chuyển message sang Dead Letter Queue sau 3 lần thất bại.

// Prompt bước 1 - Options & Trade-offs

```text
Bạn là một System Designer có kinh nghiệm thiết kế hệ thống Event-Driven Architecture cho thương mại điện tử.

Bối cảnh:
Trong hệ thống SpeedyCart, khi đơn hàng hoàn tất, hệ thống phát ra sự kiện OrderCompletedEvent. Các dịch vụ khác sẽ tiêu thụ sự kiện này để:
- Gửi email xác nhận cho khách hàng.
- Cộng điểm tích lũy thành viên.
- Thông báo cho kho đóng gói hàng.

Nhiệm vụ:
1. Đề xuất và so sánh 2 Message Broker phổ biến:
   - Apache Kafka
   - RabbitMQ
2. Lập bảng so sánh theo các tiêu chí:
   - Hiệu năng
   - Khả năng mở rộng
   - Độ tin cậy
   - Cơ chế lưu trữ message
   - Độ phù hợp với OrderCompletedEvent
   - Độ phức tạp triển khai
3. Phân tích trade-offs khi chọn Kafka hoặc RabbitMQ cho hệ thống SpeedyCart.
4. Chưa viết code ở bước này.

Định dạng đầu ra:
- Bảng so sánh.
- Phân tích ngắn.
- Kết luận lựa chọn broker phù hợp.
```

// Prompt bước 2 - What-if Scenario và Idempotency bằng Redis

```text
Tiếp tục với hệ thống Event-Driven Architecture của SpeedyCart.

What-if Scenario:
Nếu Email Service bị sập nguồn trong 3 tiếng sau khi OrderCompletedEvent đã được publish lên Broker:
1. Message trên Broker có bị mất không?
2. Khi Email Service hoạt động trở lại, làm sao đảm bảo mỗi đơn hàng chỉ gửi đúng 1 email xác nhận?
3. Làm sao chống gửi trùng email nếu consumer bị retry hoặc nhận lại message cũ?

Nhiệm vụ:
- Phân tích cơ chế lưu message của Kafka/RabbitMQ trong trường hợp consumer downtime.
- Đề xuất giải pháp Idempotency sử dụng Redis làm Idempotency Key Store.
- Thiết kế key Redis theo eventId hoặc orderId.
- Mô tả flow xử lý:
  1. Consumer nhận OrderCompletedEvent.
  2. Kiểm tra Redis xem eventId đã xử lý chưa.
  3. Nếu đã xử lý thì bỏ qua.
  4. Nếu chưa xử lý thì gửi email.
  5. Sau khi gửi email thành công thì lưu idempotency key vào Redis.
- Phân tích TTL cho idempotency key.
- Phân tích rủi ro nếu Redis lỗi.

Định dạng đầu ra:
- Phân tích sự cố.
- Kiến trúc chống trùng lặp.
- Flow xử lý.
- Rủi ro và cách xử lý.
```

// Prompt bước 3 - Code Generation with CoT

```text
Bạn là một Senior Java Developer chuyên xây dựng Kafka Consumer trong Spring Boot.

Hãy viết mã nguồn Java Spring Boot cho OrderEventListener xử lý OrderCompletedEvent.

Bối cảnh:
- Hệ thống SpeedyCart dùng Kafka để publish OrderCompletedEvent khi đơn hàng hoàn tất.
- Email Service tiêu thụ event để gửi email xác nhận cho khách hàng.
- Cần chống gửi trùng email bằng Redis Idempotency Key Store.
- Nếu Mail Server lỗi, cần retry.
- Sau 3 lần thất bại, message cần được chuyển sang Dead Letter Queue.
- Code cần logging bằng Lombok @Slf4j.

Quy trình suy luận trước khi viết code:
1. Phân tích consumer nhận event bằng @KafkaListener.
2. Phân tích key Redis dùng để kiểm tra idempotency, ví dụ order-event:{eventId}.
3. Phân tích flow:
   - Nếu eventId đã tồn tại trong Redis thì log và bỏ qua.
   - Nếu chưa tồn tại thì gọi EmailService gửi email.
   - Nếu gửi email thành công thì lưu key vào Redis với TTL.
4. Phân tích retry:
   - Nếu Mail Server lỗi thì ném exception để Kafka retry.
   - Sau 3 lần retry thất bại thì message đi vào DLQ.
5. Sau phần phân tích, hãy sinh mã nguồn Java hoàn chỉnh.

Yêu cầu code:
- Viết class OrderCompletedEvent.
- Viết interface EmailService.
- Viết class OrderEventListener.
- Dùng @KafkaListener.
- Dùng StringRedisTemplate.
- Dùng @Slf4j để log INFO, WARN, ERROR.
- Viết custom exception EmailSendingException nếu cần.
- Viết thêm Kafka configuration đơn giản thể hiện retry 3 lần và Dead Letter Queue.
- Code có comment tiếng Việt.
```

// Log chat lượt 1 - So sánh Broker

```text
USER:

Bạn là một System Designer có kinh nghiệm thiết kế hệ thống Event-Driven Architecture cho thương mại điện tử.

Bối cảnh:
Trong hệ thống SpeedyCart, khi đơn hàng hoàn tất, hệ thống phát ra sự kiện OrderCompletedEvent. Các dịch vụ khác sẽ tiêu thụ sự kiện này để:
- Gửi email xác nhận cho khách hàng.
- Cộng điểm tích lũy thành viên.
- Thông báo cho kho đóng gói hàng.

Nhiệm vụ:
1. Đề xuất và so sánh 2 Message Broker phổ biến:
   - Apache Kafka
   - RabbitMQ
2. Lập bảng so sánh theo các tiêu chí:
   - Hiệu năng
   - Khả năng mở rộng
   - Độ tin cậy
   - Cơ chế lưu trữ message
   - Độ phù hợp với OrderCompletedEvent
   - Độ phức tạp triển khai
3. Phân tích trade-offs khi chọn Kafka hoặc RabbitMQ cho hệ thống SpeedyCart.
4. Chưa viết code ở bước này.
```

```text
AI RESPONSE:

BẢNG SO SÁNH APACHE KAFKA VÀ RABBITMQ

| Tiêu chí | Apache Kafka | RabbitMQ |
|---|---|---|
| Hiệu năng | Rất cao, phù hợp throughput lớn và stream event liên tục | Cao, phù hợp message queue truyền thống |
| Khả năng mở rộng | Rất tốt nhờ partition và consumer group | Tốt, nhưng scale phức tạp hơn Kafka khi throughput cực lớn |
| Độ tin cậy | Cao, message được ghi vào log và có thể replay | Cao, hỗ trợ ack, durable queue, persistent message |
| Cơ chế lưu message | Lưu event theo log có retention time | Lưu message trong queue cho đến khi được consume/ack |
| Phù hợp với OrderCompletedEvent | Rất phù hợp nếu nhiều service cùng consume event và cần replay | Phù hợp nếu luồng xử lý dạng task queue rõ ràng |
| Độ phức tạp triển khai | Cao hơn, cần hiểu topic, partition, offset, consumer group | Dễ tiếp cận hơn, mô hình queue/exchange trực quan |
| Replay event | Rất mạnh, có thể đọc lại event theo offset | Không phải điểm mạnh chính |
| Ordering | Đảm bảo thứ tự trong cùng partition | Đảm bảo thứ tự trong queue ở mức cơ bản |

PHÂN TÍCH TRADE-OFFS

Kafka phù hợp với hệ thống có nhiều sự kiện, nhiều consumer độc lập và cần khả năng replay. Ví dụ OrderCompletedEvent có thể được Email Service, Loyalty Service và Warehouse Service cùng tiêu thụ độc lập. Kafka giúp mỗi consumer group đọc event riêng mà không ảnh hưởng nhau.

RabbitMQ phù hợp hơn với bài toán task queue, ví dụ gửi email hoặc xử lý job cụ thể. RabbitMQ dễ triển khai và dễ hiểu hơn, nhưng nếu hệ thống cần lưu lịch sử event và replay thì Kafka mạnh hơn.

KẾT LUẬN

Với SpeedyCart, nếu mục tiêu là Event-Driven Architecture lâu dài, có nhiều service tiêu thụ OrderCompletedEvent và cần khả năng replay, Kafka là lựa chọn phù hợp hơn. Nếu hệ thống nhỏ và chỉ cần queue gửi task đơn giản, RabbitMQ sẽ dễ triển khai hơn.
```

// Log chat lượt 2 - Thiết kế Idempotency bằng Redis

```text
USER:

Tiếp tục với hệ thống Event-Driven Architecture của SpeedyCart.

What-if Scenario:
Nếu Email Service bị sập nguồn trong 3 tiếng sau khi OrderCompletedEvent đã được publish lên Broker:
1. Message trên Broker có bị mất không?
2. Khi Email Service hoạt động trở lại, làm sao đảm bảo mỗi đơn hàng chỉ gửi đúng 1 email xác nhận?
3. Làm sao chống gửi trùng email nếu consumer bị retry hoặc nhận lại message cũ?

Nhiệm vụ:
- Phân tích cơ chế lưu message của Kafka/RabbitMQ trong trường hợp consumer downtime.
- Đề xuất giải pháp Idempotency sử dụng Redis làm Idempotency Key Store.
- Thiết kế key Redis theo eventId hoặc orderId.
- Mô tả flow xử lý:
  1. Consumer nhận OrderCompletedEvent.
  2. Kiểm tra Redis xem eventId đã xử lý chưa.
  3. Nếu đã xử lý thì bỏ qua.
  4. Nếu chưa xử lý thì gửi email.
  5. Sau khi gửi email thành công thì lưu idempotency key vào Redis.
- Phân tích TTL cho idempotency key.
- Phân tích rủi ro nếu Redis lỗi.
```

```text
AI RESPONSE:

PHÂN TÍCH SỰ CỐ EMAIL SERVICE DOWN 3 TIẾNG

Nếu Email Service bị sập trong 3 tiếng, message có bị mất hay không phụ thuộc vào broker và cấu hình.

Với Kafka:
- Message được lưu trong topic theo thời gian retention.
- Consumer có offset riêng.
- Nếu Email Service down, offset không được commit cho các message chưa xử lý.
- Khi service chạy lại, nó có thể tiếp tục đọc từ offset cũ.
- Message thường không mất nếu vẫn nằm trong thời gian retention.

Với RabbitMQ:
- Nếu queue được cấu hình durable và message là persistent, message sẽ được giữ lại.
- Nếu consumer down, message vẫn nằm trong queue cho đến khi được ack.
- Khi consumer hoạt động lại, message được gửi lại để xử lý.

VẤN ĐỀ GỬI TRÙNG EMAIL

Trong hệ thống message broker, việc nhận lại message là bình thường. Consumer có thể nhận lại event nếu:
- Xử lý xong nhưng chưa kịp commit offset.
- Consumer crash sau khi gửi email nhưng trước khi ack.
- Retry được kích hoạt do lỗi tạm thời.

Vì vậy, consumer cần xử lý idempotent, tức là cùng một event được xử lý nhiều lần nhưng kết quả chỉ xảy ra một lần.

GIẢI PHÁP REDIS IDEMPOTENCY KEY STORE

Thiết kế Redis key:
order-email-sent:{eventId}

Hoặc:
order-email-sent:{orderId}

Nên ưu tiên eventId nếu mỗi event là duy nhất. Nếu mục tiêu là mỗi đơn hàng chỉ gửi một email xác nhận, có thể dùng orderId.

Flow xử lý:

1. Email Consumer nhận OrderCompletedEvent.
2. Tạo Redis key: order-email-sent:{eventId}.
3. Kiểm tra Redis xem key đã tồn tại chưa.
4. Nếu key tồn tại:
   - Log rằng event đã được xử lý.
   - Bỏ qua, không gửi email nữa.
5. Nếu key chưa tồn tại:
   - Gọi EmailService gửi email.
6. Nếu gửi email thành công:
   - Ghi key vào Redis với TTL, ví dụ 7 ngày hoặc 30 ngày.
7. Nếu gửi email thất bại:
   - Không ghi key.
   - Ném exception để Kafka/RabbitMQ retry.

TTL CHO IDEMPOTENCY KEY

TTL nên đủ dài để cover thời gian retry, replay và xử lý sự cố.
Ví dụ:
- 7 ngày nếu chỉ cần chống trùng trong ngắn hạn.
- 30 ngày nếu đơn hàng có thể được replay để audit.

RỦI RO NẾU REDIS LỖI

Nếu Redis lỗi khi kiểm tra idempotency:
- Nếu vẫn gửi email thì có rủi ro gửi trùng.
- Nếu chặn xử lý thì có thể trì hoãn email nhưng an toàn hơn.

Với email xác nhận đơn hàng, có thể chọn fail-closed tạm thời:
- Không gửi email khi không kiểm tra được idempotency.
- Ném exception để broker retry sau.
- Log lỗi Redis để đội vận hành xử lý.
```

// Log chat lượt 3 - Sinh mã nguồn Kafka Consumer

```text
USER:

Bạn là một Senior Java Developer chuyên xây dựng Kafka Consumer trong Spring Boot.

Hãy viết mã nguồn Java Spring Boot cho OrderEventListener xử lý OrderCompletedEvent.

Bối cảnh:
- Hệ thống SpeedyCart dùng Kafka để publish OrderCompletedEvent khi đơn hàng hoàn tất.
- Email Service tiêu thụ event để gửi email xác nhận cho khách hàng.
- Cần chống gửi trùng email bằng Redis Idempotency Key Store.
- Nếu Mail Server lỗi, cần retry.
- Sau 3 lần thất bại, message cần được chuyển sang Dead Letter Queue.
- Code cần logging bằng Lombok @Slf4j.

Quy trình suy luận trước khi viết code:
1. Phân tích consumer nhận event bằng @KafkaListener.
2. Phân tích key Redis dùng để kiểm tra idempotency, ví dụ order-event:{eventId}.
3. Phân tích flow:
   - Nếu eventId đã tồn tại trong Redis thì log và bỏ qua.
   - Nếu chưa tồn tại thì gọi EmailService gửi email.
   - Nếu gửi email thành công thì lưu key vào Redis với TTL.
4. Phân tích retry:
   - Nếu Mail Server lỗi thì ném exception để Kafka retry.
   - Sau 3 lần retry thất bại thì message đi vào DLQ.
5. Sau phần phân tích, hãy sinh mã nguồn Java hoàn chỉnh.

Yêu cầu code:
- Viết class OrderCompletedEvent.
- Viết interface EmailService.
- Viết class OrderEventListener.
- Dùng @KafkaListener.
- Dùng StringRedisTemplate.
- Dùng @Slf4j để log INFO, WARN, ERROR.
- Viết custom exception EmailSendingException nếu cần.
- Viết thêm Kafka configuration đơn giản thể hiện retry 3 lần và Dead Letter Queue.
- Code có comment tiếng Việt.
```

```text
AI RESPONSE:

PHÂN TÍCH TRƯỚC KHI VIẾT CODE

1. Kafka Consumer:
OrderEventListener sử dụng @KafkaListener để lắng nghe topic order-completed-events.

2. Redis Idempotency Key:
Mỗi event sẽ có một key:
order-email-sent:{eventId}

Nếu key đã tồn tại, tức là email cho event đó đã được gửi thành công trước đó.

3. Flow xử lý:
- Consumer nhận OrderCompletedEvent.
- Kiểm tra event có hợp lệ không.
- Kiểm tra Redis key.
- Nếu key đã tồn tại thì bỏ qua.
- Nếu key chưa tồn tại thì gọi EmailService.
- Sau khi gửi email thành công thì lưu Redis key với TTL 30 ngày.

4. Retry và DLQ:
Nếu EmailService lỗi, consumer sẽ ném EmailSendingException.
Kafka ErrorHandler sẽ retry 3 lần.
Nếu vẫn thất bại, message sẽ được chuyển sang topic DLQ.
```

```java
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class OrderCompletedEvent {

    private String eventId;
    private Long orderId;
    private Long customerId;
    private String customerEmail;
    private Double totalAmount;
}
```

```java
public interface EmailService {

    void sendOrderConfirmationEmail(OrderCompletedEvent event);
}
```

```java
public class EmailSendingException extends RuntimeException {

    public EmailSendingException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

```java
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private static final String IDEMPOTENCY_KEY_PREFIX =
            "order-email-sent:";

    private static final Duration IDEMPOTENCY_TTL =
            Duration.ofDays(30);

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    @KafkaListener(
            topics = "order-completed-events",
            groupId = "email-service-group"
    )
    public void handleOrderCompletedEvent(OrderCompletedEvent event) {

        validateEvent(event);

        String redisKey = IDEMPOTENCY_KEY_PREFIX + event.getEventId();

        try {
            Boolean alreadyProcessed = redisTemplate.hasKey(redisKey);

            if (Boolean.TRUE.equals(alreadyProcessed)) {
                log.info(
                        "OrderCompletedEvent already processed. eventId={}, orderId={}",
                        event.getEventId(),
                        event.getOrderId()
                );
                return;
            }

            log.info(
                    "Start sending confirmation email. eventId={}, orderId={}, email={}",
                    event.getEventId(),
                    event.getOrderId(),
                    maskEmail(event.getCustomerEmail())
            );

            emailService.sendOrderConfirmationEmail(event);

            redisTemplate.opsForValue().set(
                    redisKey,
                    "SENT",
                    IDEMPOTENCY_TTL
            );

            log.info(
                    "Confirmation email sent successfully. eventId={}, orderId={}",
                    event.getEventId(),
                    event.getOrderId()
            );

        } catch (RedisConnectionFailureException exception) {

            log.error(
                    "Redis connection failed while checking idempotency. eventId={}, orderId={}",
                    event.getEventId(),
                    event.getOrderId(),
                    exception
            );

            throw exception;

        } catch (Exception exception) {

            log.error(
                    "Failed to send confirmation email. eventId={}, orderId={}, reason={}",
                    event.getEventId(),
                    event.getOrderId(),
                    exception.getMessage(),
                    exception
            );

            throw new EmailSendingException(
                    "Failed to send confirmation email for orderId="
                            + event.getOrderId(),
                    exception
            );
        }
    }

    private void validateEvent(OrderCompletedEvent event) {

        if (event == null) {
            throw new IllegalArgumentException(
                    "OrderCompletedEvent must not be null"
            );
        }

        if (event.getEventId() == null || event.getEventId().trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Event id must not be null or empty"
            );
        }

        if (event.getOrderId() == null) {
            throw new IllegalArgumentException(
                    "Order id must not be null"
            );
        }

        if (event.getCustomerEmail() == null
                || event.getCustomerEmail().trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "Customer email must not be null or empty"
            );
        }
    }

    private String maskEmail(String email) {

        if (email == null || !email.contains("@")) {
            return "****";
        }

        String[] parts = email.split("@");

        if (parts[0].length() <= 2) {
            return "**@" + parts[1];
        }

        return parts[0].substring(0, 2) + "***@" + parts[1];
    }
}
```

```java
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerConfig {

    /*
     * Cấu hình retry 3 lần.
     * Nếu sau 3 lần vẫn thất bại, message sẽ được gửi sang DLQ.
     */
    @Bean
    public DefaultErrorHandler defaultErrorHandler(
            KafkaTemplate<Object, Object> kafkaTemplate
    ) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, exception) -> new TopicPartition(
                                record.topic() + ".DLQ",
                                record.partition()
                        )
                );

        FixedBackOff fixedBackOff = new FixedBackOff(
                1000L,
                3L
        );

        return new DefaultErrorHandler(
                recoverer,
                fixedBackOff
        );
    }
}
```

// Nhận xét cá nhân

Qua bài này, em thấy Event-Driven Architecture giúp API đặt hàng phản hồi nhanh hơn vì các hành động phụ như gửi email, cộng điểm và thông báo kho được tách khỏi luồng chính. Tuy nhiên, khi dùng message broker, hệ thống phải xử lý các vấn đề thực tế như consumer downtime, retry, gửi trùng message và DLQ.

Quy trình 3 bước giúp em đi từ lựa chọn broker, phân tích sự cố, đến sinh code Kafka Consumer. Đặc biệt, việc dùng Redis làm Idempotency Key Store giúp tránh gửi trùng email nếu consumer retry hoặc nhận lại event cũ.