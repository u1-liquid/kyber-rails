class ChatConnection < ActionCable::Connection::Base
  identified_by :guest

  def connect
    self.guest = cookies.signed[:guest]
    reject_unauthorized_connection unless guest.present?
  end
end
