# vihi-notification-service

Push notification and in-app notification service for the Vihi platform. Handles device registration, notification delivery via FCM, and notification preferences.

## Features

- **Push Notifications**: Firebase Cloud Messaging (FCM) integration
- **In-App Notifications**: TimescaleDB for efficient notification storage
- **Device Management**: Register/unregister devices for push notifications
- **User Preferences**: Granular control over notification types
- **Event-Driven**: Consumes NATS events from other services
- **Real-time**: Optional streaming notifications (future)

## Architecture

```
vihi-notification-service
├── cmd/server/main.go
├── internal/
│   ├── config/           # Configuration management
│   ├── handler/          # Connect-RPC handlers
│   ├── service/          # Business logic
│   ├── repository/       # Database operations
│   ├── consumer/         # NATS event consumers
│   ├── models/           # Domain models
│   └── middleware/       # Auth and logging
├── migrations/           # TimescaleDB migrations
└── pkg/
    └── fcm/              # FCM client
```

## Notification Types

| Type | Trigger | Priority |
|------|---------|----------|
| `like` | User likes your video | Normal |
| `comment` | User comments on your video | Normal |
| `follow` | User follows you | High |
| `mention` | User mentions you | High |
| `reply` | User replies to your comment | Normal |
| `video_ready` | Video processing complete | High |
| `milestone` | Creator milestone | High |
| `trending` | Your video is trending | High |
| `message` | New chat message | High |

## Database

Uses **TimescaleDB** (PostgreSQL extension) for:
- Automatic time-based partitioning
- Compression of old notifications (7+ days)
- Retention policies (90 days)
- Efficient time-series queries

## Setup

1. Copy environment file:
   ```bash
   cp env.example .env
   ```

2. Update `.env` with your configuration

3. Run database migrations:
   ```bash
   make migrate-up
   ```

4. Start the service:
   ```bash
   make run
   ```

## FCM Setup

1. Create a Firebase project
2. Download the **full** service account JSON (Firebase Console → Project settings → Service accounts → Generate new private key). The file must contain `"type": "service_account"` and `"project_id": "your-project-id"`.
3. Set `FCM_CREDENTIALS` to the JSON file path (project ID is read from the JSON; no separate env var).
4. Enable FCM: `FCM_ENABLED=true`

**Kubernetes / External Secrets:** The secret key `fcm.credentials_json` must be the **raw** full Google service account JSON (not base64, not a partial object). It is mounted at the path set in `FCM_CREDENTIALS` (e.g. `/etc/notification-service/fcm-credentials.json`). Project ID is read from the JSON; do not set `FCM_PROJECT_ID`. If the service logs "expected Google service account JSON with \"type\": \"service_account\"", the secret value is wrong or incomplete—re-sync from the downloaded JSON file.

## Chat notifications

Chat message push notifications are only created when the recipient is **offline**. **vihi-chat-service** checks presence (Redis) before publishing to NATS; this service only receives events for offline recipients and sends one FCM per event. Chat notifications use a collapse key per (recipient, sender) so the device replaces previous chat notifications from the same sender.

## NATS Subjects Consumed

The service consumes from versioned subjects (format `vihi.<domain>.<stream>.v1`):

- `vihi.interaction.engagement.events.v1` - Like, comment, share events (CloudEvents)
- `vihi.user.events.v1` - User events (e.g. follow)
- `vihi.video.processing.events.v1` - Video processing/status (e.g. video processed)
- `vihi.chat.events.v1` - Chat events (messages, reactions, etc.)

## API Endpoints

### Device Management
- `RegisterDevice` - Register device for push notifications
- `UnregisterDevice` - Remove device
- `ListDevices` - Get all user devices

### Notifications
- `GetNotifications` - Get notification list
- `MarkAsRead` - Mark notification as read
- `MarkAllAsRead` - Mark all as read
- `GetUnreadCount` - Get unread count
- `DeleteNotification` - Delete a notification

### Preferences
- `GetPreferences` - Get user preferences
- `UpdatePreferences` - Update preferences

## License

Proprietary - Neosenth

