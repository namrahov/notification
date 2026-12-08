package az.notification.delivery;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

interface DeliveryAttemptRepository extends JpaRepository<DeliveryAttempt, UUID> {
    Optional<DeliveryAttempt> findByDeliveryIdAndAttemptNumber(UUID deliveryId, int attemptNumber);

    Optional<DeliveryAttempt> findByProviderIdAndProviderMessageId(String providerId, String providerMessageId);
}
