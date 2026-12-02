require "http/headers"

module NATS
  struct Message
    getter subject : String
    getter reply_to : String?
    protected setter reply_to
    getter headers : Headers { Headers.new }
    getter data_string : String

    alias Headers = HTTP::Headers

    def initialize(@subject, data @data_string, @reply_to = nil, @headers = nil)
    end

    def data
      data_string.to_slice
    end

    @[Deprecated("Instantiating a new IO::Memory for each message made them heavier than intended, so we're now recommending using `msg.data_string`")]
    def body_io
      @body_io ||= IO::Memory.new(@body)
    end

    @[Deprecated("In order to align with other NATS clients, we use `data` as the method to return the message payload. We also provide `NATS::Message#data_string` to get the message data as a string to avoid intermediate allocations.")]
    def body
      data
    end

    protected def with_reply_to(reply_to : String?)
      self.class.new(
        subject: subject,
        data: data_string,
        reply_to: reply_to,
        headers: headers,
      )
    end
  end
end
