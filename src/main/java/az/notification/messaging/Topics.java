package az.notification.messaging;

import az.notification.delivery.Channel;

public final class Topics {
    public static final String ORDER_CREATED = "order-created";
    public static final String PUSH = "notification-push";
    public static final String EMAIL = "notification-email";
    public static final String SMS = "notification-sms";

    private Topics() {
    }

    public static String forChannel(Channel channel) {
        return switch (channel) {
            case PUSH -> PUSH;
            case EMAIL -> EMAIL;
            case SMS -> SMS;
        };
    }
}
