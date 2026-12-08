package az.notification.delivery;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface DeliveryRepository extends JpaRepository<Delivery, UUID> {
    List<Delivery> findAllByEventIdAndUserIdAndNotificationTypeAndStatusNot(
            UUID eventId, long userId, NotificationType notificationType, DeliveryStatus status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select d from Delivery d where d.id = :id")
    Optional<Delivery> findForUpdate(UUID id);
}
