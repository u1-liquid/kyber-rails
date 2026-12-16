class MessagesChannel < ActionCable::Channel::Base
  include Kyber::Rails::Channel

  private

  def subscribed
    messages = Message.where(room_id: Room::LOBBY).select(:id, :author, :body).order(id: :desc).limit(50)
    stream_from_query messages, policy: RoomAccess, context: { room_id: Room::LOBBY }
  end
end
