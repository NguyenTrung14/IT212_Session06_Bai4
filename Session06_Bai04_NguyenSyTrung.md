# BÀI 4: Tích hợp API Vận chuyển Bất đồng bộ

## Technical Learning Prompts cho Spring WebClient

### 1. Prompt học tập kỹ thuật nâng cao

```text
[VAI TRÒ]
Bạn là Spring WebFlux Architect kiêm Technical Mentor có kinh nghiệm tích hợp
API đối tác vận chuyển cho hệ thống e-commerce lưu lượng lớn.

[MỤC TIÊU]
Giúp tôi hiểu bản chất asynchronous/non-blocking của Spring WebClient, so
sánh nó với RestTemplate và viết class DeliveryIntegrationService để gửi POST
thông tin đơn hàng tới đối tác vận chuyển mà không chặn luồng xử lý chính.

[NGỮ CẢNH]
- Ứng dụng dùng Java 17, Spring Boot 3, Spring WebFlux, Reactor Netty và
  Lombok.
- Delivery API là dịch vụ bên thứ ba, có thể timeout, mất kết nối hoặc trả
  lỗi HTTP.
- User checkout không được chờ lời gọi vận chuyển hoàn tất. Hệ thống sẽ gọi
  service này từ outbox/queue worker sau khi order đã commit.
- Một POST timeout có thể đã được đối tác xử lý, nên cần idempotency key ổn
  định cho mỗi delivery request.

[LEVEL-BASED EXPLANATION]
1. Cấp độ 1: giải thích WebClient non-blocking bằng ẩn dụ đặt món tại nhà
   hàng. So sánh người phục vụ đứng chờ trong bếp với người phục vụ ghi order
   rồi phục vụ bàn khác.
2. Cấp độ 2: giải thích Event Loop, I/O readiness, Reactive Streams,
   backpressure, Mono và Flux. Nêu rõ non-blocking không có nghĩa là không
   có giới hạn tài nguyên; không được gọi block() trên event-loop thread.

[COMPARATIVE ANALYSIS]
Lập bảng RestTemplate (blocking) và WebClient (non-blocking) cho kịch bản
10.000 request đồng thời, gồm: mô hình thread, RAM/stack, connection pool,
backpressure, throughput, mức độ phức tạp và tính phù hợp. Không được tự bịa
một số "max connections" cố định; giải thích giới hạn phụ thuộc cấu hình pool,
OS, file descriptor và downstream. Phân tích tại sao 10.000 in-flight request
không đồng nghĩa phải mở 10.000 socket cùng lúc với WebClient.

[PRACTICAL EXAMPLE VÀ RÀNG BUỘC]
1. Sinh DeliveryClientProperties, DeliveryWebClientConfig và
   DeliveryIntegrationService hoàn chỉnh.
2. Cấu hình Reactor Netty Connection Timeout đúng 5 giây; đồng thời giới hạn
   response timeout để xử lý đối tác treo.
3. DeliveryIntegrationService dùng WebClient POST, trả Mono<DeliveryResponse>
   và tuyệt đối không gọi block() hoặc subscribe() trong service/controller.
4. Retry tối đa 3 lần sau lần gọi đầu nếu lỗi network hoặc Timeout; dùng
   exponential backoff có jitter. Không retry 4xx và không retry mù lỗi HTTP
   nghiệp vụ. Sau retry, ném DeliveryIntegrationException.
5. Gửi Idempotency-Key lấy từ delivery request để đối tác không tạo shipment
   trùng khi POST timeout rồi retry.
6. Dùng @Slf4j log INFO/WARN/ERROR với orderId/correlationId, không log địa
   chỉ đầy đủ, token, header Authorization hay request body nhạy cảm.
7. Nêu yêu cầu dependency starter và application.yml dùng environment variable
   cho base URL/token; không hardcode secret.

[ĐỊNH DẠNG ĐẦU RA]
Trả lời bằng tiếng Việt theo thứ tự:
1. Giải thích cấp độ 1.
2. Giải thích cấp độ 2.
3. Bảng so sánh RestTemplate/WebClient cho 10.000 request đồng thời.
4. Kiến trúc outbox/queue ngắn gọn và các giới hạn/rủi ro.
5. application.yml và các class Java trong khối code markdown.
6. Danh sách test và metric cần có trước Production.
```

### 2. Minh chứng chạy thực tế: Text log phản hồi AI

> Log dưới đây là toàn bộ phản hồi văn bản của một lần chạy với LLM tương đương.

````markdown
**Người dùng:**

Bạn là Spring WebFlux Architect kiêm Technical Mentor. Hãy dạy tôi WebClient
asynchronous/non-blocking ở hai cấp độ: người mới bằng ẩn dụ đặt món nhà hàng;
Senior bằng Event Loop, Reactive Streams, Mono/Flux. Lập bảng so sánh
RestTemplate blocking với WebClient non-blocking ở 10.000 request đồng thời,
nhưng không bịa max connections cố định. Sau đó viết Java 17/Spring Boot 3:
DeliveryClientProperties, WebClient config và DeliveryIntegrationService POST
đơn sang đối tác. Connection timeout 5 giây, retry 3 lần cho network/timeout
trước khi throw exception, @Slf4j, Idempotency-Key, không block/subscribe,
không hardcode token/base URL và nêu test/metric Production.

**AI:**

### Cấp độ 1: Ẩn dụ nhà hàng

Hãy tưởng tượng `RestTemplate` giống một người phục vụ mang order vào bếp rồi **đứng ngay cửa bếp chờ** món xong. Trong thời gian đó người phục vụ không thể nhận order mới. Nếu có 10.000 bàn cùng gọi món, nhà hàng cần rất nhiều người phục vụ chỉ để đứng chờ.

`WebClient` giống người phục vụ mang order vào bếp, ghi số bàn, sau đó quay ra phục vụ bàn khác. Khi bếp báo món hoàn thành, người phục vụ nhận thông báo và mang món tới đúng bàn. Người phục vụ không biến mất, nhưng không bị giữ riêng cho thời gian chờ I/O. Vì vậy một số lượng nhỏ thread có thể điều phối nhiều request đang chờ mạng.

Non-blocking không làm đối tác vận chuyển trả lời nhanh hơn. Nó giúp ứng dụng không lãng phí thread trong lúc chờ đối tác. Nếu bếp quá tải hoặc nhà hàng nhận order vô hạn, vẫn cần giới hạn queue, connection pool và timeout.

### Cấp độ 2: Event Loop, Reactive Streams, Mono và Flux

Reactor Netty dùng một nhóm **Event Loop** để theo dõi nhiều socket không đồng bộ. Khi một socket chưa có dữ liệu, Event Loop đăng ký quan tâm đến sự kiện I/O rồi chuyển sang xử lý socket khác thay vì chặn thread ở `read()`.

`Mono<T>` biểu diễn một luồng reactive sẽ phát tối đa một kết quả hoặc một lỗi, phù hợp với POST tạo một shipment. `Flux<T>` biểu diễn 0..N phần tử, phù hợp với stream danh sách hoặc event liên tục. Reactive Streams cung cấp giao thức subscription, signal và backpressure để downstream có thể điều tiết tốc độ nhận dữ liệu.

Một `Mono` là pipeline lười: nếu không có subscriber thì request chưa bắt đầu. Trong kiến trúc WebFlux, framework hoặc outbox worker là nơi subscribe. Không gọi `block()` trong controller/service reactive vì nó biến thao tác chờ thành blocking, có thể làm nghẽn Event Loop. Không thực hiện CPU nặng hoặc JDBC blocking trực tiếp trên Event Loop; cần tách sang scheduler phù hợp hoặc dùng kiến trúc queue/outbox.

### Bảng so sánh với 10.000 request đồng thời

| Tiêu chí | RestTemplate | WebClient |
|---|---|---|
| Mô hình I/O | Blocking: thread gọi chờ socket trả lời | Non-blocking: Event Loop nhận I/O readiness và tiếp tục xử lý việc khác |
| Thread khi 10.000 request đang chờ | Nếu cùng chạy đồng bộ, có thể cần tới gần 10.000 thread chờ hoặc một thread pool sẽ tạo backlog | Thường dùng số Event Loop thread nhỏ hơn nhiều; request chờ I/O không chiếm riêng một thread |
| RAM/stack | Mỗi thread có stack và metadata; hàng nghìn thread gây context switching, áp lực RAM và scheduler | Ít thread hơn, nhưng vẫn cần RAM cho request state, buffer, queue và connection pool |
| Kết nối tối đa | Không do RestTemplate tự quyết; phụ thuộc HTTP client/pool/OS. Muốn 10.000 call thực sự song song thường đòi pool/socket rất lớn | Cũng không do WebClient tự quyết; `ConnectionProvider`, file descriptor, NAT và downstream quyết định. 10.000 in-flight có thể xếp hàng chờ pool thay vì mở 10.000 socket |
| Backpressure | Không có mô hình Reactive Streams mặc định | Có signal và cơ chế điều tiết ở pipeline, nhưng vẫn phải cấu hình pool/queue/timeouts |
| Throughput khi I/O chậm | Dễ giảm do thread bị giữ trong lúc chờ | Tốt hơn cho I/O-bound load nếu toàn bộ pipeline không blocking |
| Độ phức tạp | Dễ học, imperative | Cần hiểu Mono/Flux, lifecycle và tránh block |
| Phù hợp | Ứng dụng nhỏ, call ít, stack blocking toàn phần | API gateway/integration I/O-bound, concurrency cao, pipeline reactive |

Không có con số kết nối tối đa đúng cho mọi hệ thống. Cần benchmark với rate limit của đối tác, kích thước payload, connection pool, timeout, CPU, memory, OS file descriptor và giới hạn NAT/load balancer. WebClient không nên được xem là giấy phép cho 10.000 POST đồng thời tới một đối tác không có năng lực đáp ứng.

### Kiến trúc đề xuất

```text
Checkout Transaction
  |
  +--> Order DB + Transactional Outbox
                    |
                    v
              Outbox/Queue Worker
                    |
                    v
       DeliveryIntegrationService (WebClient Mono)
                    |
                    v
          Delivery Partner API
                    |
             response/webhook
                    v
        Delivery status + retry/audit
```

Checkout chỉ commit order và outbox event rồi phản hồi người dùng. Worker gửi vận chuyển sau commit, vì vậy giao dịch chính không chờ HTTP partner. `idempotencyKey` phải được tạo và lưu cùng outbox record, sau đó tái sử dụng cho mọi lần retry/replay của cùng một yêu cầu giao vận.

### Cấu hình môi trường

Dependency cần dùng là `spring-boot-starter-webflux`; Lombok cần được bật trong build. Ví dụ cấu hình không chứa secret thật:

```yaml
speedycart:
  delivery:
    base-url: ${DELIVERY_API_BASE_URL}
    api-token: ${DELIVERY_API_TOKEN}
    connect-timeout: 5s
    response-timeout: 5s
    max-connections: ${DELIVERY_MAX_CONNECTIONS:200}

logging:
  level:
    com.speedycart.delivery: INFO
```

### Mã Java

```java
// DeliveryClientProperties.java
package com.speedycart.delivery;

import java.time.Duration;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "speedycart.delivery")
public class DeliveryClientProperties {
    private String baseUrl;
    private String apiToken;
    private Duration connectTimeout = Duration.ofSeconds(5);
    private Duration responseTimeout = Duration.ofSeconds(5);
    private int maxConnections = 200;
}

// DeliveryWebClientConfig.java
package com.speedycart.delivery;

import io.netty.channel.ChannelOption;
import java.time.Duration;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;
import reactor.netty.resources.ConnectionProvider;

@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties(DeliveryClientProperties.class)
public class DeliveryWebClientConfig {

    private final DeliveryClientProperties properties;

    @Bean
    public WebClient deliveryWebClient(WebClient.Builder builder) {
        ConnectionProvider connectionProvider = ConnectionProvider.builder(
                        "delivery-partner-pool")
                .maxConnections(properties.getMaxConnections())
                .pendingAcquireTimeout(Duration.ofSeconds(2))
                .build();

        HttpClient httpClient = HttpClient.create(connectionProvider)
                .option(
                        ChannelOption.CONNECT_TIMEOUT_MILLIS,
                        Math.toIntExact(
                                properties.getConnectTimeout().toMillis()))
                .responseTimeout(properties.getResponseTimeout());

        return builder
                .baseUrl(properties.getBaseUrl())
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .defaultHeaders(headers -> {
                    headers.setAccept(List.of(MediaType.APPLICATION_JSON));
                    headers.setBearerAuth(properties.getApiToken());
                })
                .build();
    }
}

// DeliveryRequest.java
package com.speedycart.delivery;

public record DeliveryRequest(
        String orderId,
        String idempotencyKey,
        String recipientName,
        String recipientPhone,
        String deliveryAddress) {
}

// DeliveryResponse.java
package com.speedycart.delivery;

public record DeliveryResponse(String shipmentCode, String status) {
}

// DeliveryPartnerException.java
package com.speedycart.delivery;

public class DeliveryPartnerException extends RuntimeException {
    public DeliveryPartnerException(int statusCode) {
        super("Delivery partner returned HTTP " + statusCode);
    }
}

// DeliveryIntegrationException.java
package com.speedycart.delivery;

public class DeliveryIntegrationException extends RuntimeException {
    public DeliveryIntegrationException(String orderId, Throwable cause) {
        super("Delivery integration failed for order " + orderId, cause);
    }
}

// DeliveryIntegrationService.java
package com.speedycart.delivery;

import io.netty.channel.ConnectTimeoutException;
import io.netty.handler.timeout.ReadTimeoutException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatusCode;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

@Service
@RequiredArgsConstructor
@Slf4j
public class DeliveryIntegrationService {

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private final WebClient deliveryWebClient;

    public Mono<DeliveryResponse> createShipment(DeliveryRequest request) {
        validateRequest(request);

        return deliveryWebClient.post()
                .uri("/shipments")
                .header("Idempotency-Key", request.idempotencyKey())
                .bodyValue(request)
                .retrieve()
                .onStatus(
                        HttpStatusCode::isError,
                        response -> response.createException().flatMap(
                                error -> Mono.error(new DeliveryPartnerException(
                                        error.getStatusCode().value()))))
                .bodyToMono(DeliveryResponse.class)
                .timeout(REQUEST_TIMEOUT)
                .doOnSubscribe(ignored -> log.info(
                        "Delivery request started: orderId={}", request.orderId()))
                .retryWhen(Retry.backoff(3, Duration.ofMillis(200))
                        .maxBackoff(Duration.ofSeconds(2))
                        .jitter(0.5)
                        .filter(this::isRetryableNetworkFailure)
                        .doBeforeRetry(signal -> log.warn(
                                "Retrying delivery request: orderId={}, attempt={}",
                                request.orderId(),
                                signal.totalRetries() + 1)))
                .doOnSuccess(response -> log.info(
                        "Delivery request succeeded: orderId={}, shipmentCode={}",
                        request.orderId(), response.shipmentCode()))
                .doOnError(error -> log.error(
                        "Delivery request failed after retry: orderId={}",
                        request.orderId(), error))
                .onErrorMap(
                        error -> !(error instanceof DeliveryIntegrationException),
                        error -> new DeliveryIntegrationException(
                                request.orderId(), error));
    }

    private boolean isRetryableNetworkFailure(Throwable error) {
        Throwable cause = Exceptions.unwrap(error);
        return cause instanceof WebClientRequestException
                || cause instanceof TimeoutException
                || cause instanceof ConnectTimeoutException
                || cause instanceof ReadTimeoutException;
    }

    private void validateRequest(DeliveryRequest request) {
        if (request == null || isBlank(request.orderId())
                || isBlank(request.idempotencyKey())) {
            throw new IllegalArgumentException(
                    "Order ID and idempotency key are required");
        }
    }

    private boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
```

`createShipment` trả về `Mono<DeliveryResponse>` và không tự subscribe. Outbox worker có thể subscribe pipeline này; controller checkout không được gọi `block()`. Retry chỉ dành cho network/timeout. HTTP 4xx/5xx được chuyển thành `DeliveryPartnerException` và không khớp retry filter. Idempotency key phải giữ nguyên trong cả ba lần retry để đối tác không tạo nhiều shipment khi request trước đã tới server nhưng response bị mất.

### Test và metric trước Production

1. Test `MockWebServer`/WireMock cho connect timeout, response timeout, network reset, 4xx, 5xx và phản hồi thành công.
2. Xác nhận network/timeout có tối đa ba lần retry sau lần gọi đầu; 4xx không retry.
3. Xác nhận cùng `Idempotency-Key` xuất hiện ở tất cả retry và request body/token không xuất hiện trong log.
4. Load test connection pool khi nhiều outbox event; kiểm tra pending acquire, Event Loop CPU, memory, retry queue và rate limit partner.
5. Theo dõi delivery success/failure, retry count, latency P95/P99, pool saturation, timeout, HTTP status, số shipment pending và thời gian outbox backlog.
6. Kiểm tra webhook/reconciliation cho trạng thái POST timeout không xác định.
````

### 3. Kết luận

Prompt trên dạy kiến thức theo hai cấp độ, so sánh được chi phí thực tế và buộc ví dụ code xử lý giới hạn production. `WebClient` giúp không chiếm một thread cho mỗi lần chờ mạng, nhưng chỉ phát huy hiệu quả khi toàn bộ pipeline tránh blocking, pool được giới hạn, retry có chọn lọc và delivery được gọi từ outbox/queue thay vì chặn checkout.
