class MessagesController < ActionController::Base
  protect_from_forgery with: :exception

  def index
    @guest = cookies.signed[:guest] || "Guest #{SecureRandom.hex(4)}"
    cookies.signed[:guest] = { value: @guest, httponly: true, same_site: :strict }
  end

  def create
    guest = cookies.signed[:guest]
    return head :forbidden unless guest && RoomAccess.call(room_id: Room::LOBBY)
    body = params[:body]
    return head :bad_request unless body.is_a?(String) && !body.include?("\0")

    message = Message.new(author: guest, body: body.strip)
    head(message.save ? :created : :unprocessable_content)
  end
end
