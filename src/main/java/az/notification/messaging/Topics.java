package az.notification.messaging;

import az.notification.delivery.Channel;
import az.notification.delivery.NotificationType;

public final class Topics {
    public static final String ORDER_CREATED = "order-created";
    public static final String PUSH = "notification-push";
    public static final String EMAIL = "notification-email";
    public static final String SMS = "notification-sms";
    public static final String SMS_OTP_REQUESTED = "sms-otp-requested";
    public static final String SMS_MARKETING_REQUESTED = "sms-marketing-requested";
    public static final String SMS_OTP = "sms-otp";
    public static final String SMS_MARKETING = "sms-marketing";
    public static final String DEAD_LETTER = "notification-dlq";

    private Topics() {
    }

    public static String forDelivery(Channel channel, NotificationType type) {
        return switch (channel) {
            case PUSH -> PUSH;
            case EMAIL -> EMAIL;
            case SMS -> switch (type) {
                case ORDER_CREATED -> SMS;
                case OTP -> SMS_OTP;
                case MARKETING -> SMS_MARKETING;
            };
        };
    }
}
