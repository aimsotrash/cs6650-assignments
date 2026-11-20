package model;

public class ResponseMsg {
  private String message;
  // assignment 3: a 201 for a swipe also returns its eventId, for GET /skiers/{id}/stats?after=<eventId>
  // (gson leaves it out when it's null)
  private String eventId;

  public ResponseMsg() {}

  public ResponseMsg(String message) {
    this.message = message;
  }

  public ResponseMsg(String message, String eventId) {
    this.message = message;
    this.eventId = eventId;
  }

  public String getMessage() { return message; }
  public void setMessage(String message) { this.message = message; }
}