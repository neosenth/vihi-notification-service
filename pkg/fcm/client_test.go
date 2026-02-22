package fcm

import "testing"

func TestBuildMessageWithCollapseKey_SetsImageAndTruncates(t *testing.T) {
	longTitle := ""
	for i := 0; i < 300; i++ {
		longTitle += "a"
	}
	longBody := ""
	for i := 0; i < 1400; i++ {
		longBody += "b"
	}
	longCollapse := ""
	for i := 0; i < 120; i++ {
		longCollapse += "c"
	}
	msg := BuildMessageWithCollapseKey(
		longTitle,
		longBody,
		map[string]string{"k": "v"},
		"high",
		longCollapse,
		"https://cdn.example.com/thumb.jpg",
	)
	if msg.Notification == nil {
		t.Fatal("notification should be present")
	}
	if msg.Notification.Image != "https://cdn.example.com/thumb.jpg" {
		t.Fatalf("unexpected image: %q", msg.Notification.Image)
	}
	if len(msg.Notification.Title) > maxNotificationTitleBytes {
		t.Fatalf("title exceeds max bytes: %d", len(msg.Notification.Title))
	}
	if len(msg.Notification.Body) > maxNotificationBodyBytes {
		t.Fatalf("body exceeds max bytes: %d", len(msg.Notification.Body))
	}
	if msg.Android == nil || len(msg.Android.CollapseKey) > maxCollapseKeyBytes {
		t.Fatal("android collapse key should be truncated and set")
	}
	if msg.APNS == nil || len(msg.APNS.Headers["apns-collapse-id"]) > maxCollapseKeyBytes {
		t.Fatal("apns collapse id should be truncated and set")
	}
}
