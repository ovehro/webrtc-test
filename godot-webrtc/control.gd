extends Control

var p1 = WebRTCPeerConnection.new()
var chat_channel = p1.create_data_channel("chat", {"id": 1, "negotiated": true})

var signaling_ws = WebrtcSignalingConnection.new()

func on_session_description_created(type: String, sdp: String):
	p1.set_local_description(type, sdp)
	signaling_ws.send_sdp_offer(sdp)

func on_ice_candidate_created(media: String, index: int, name: String):
	print("on_ice_candidate_created")
	print("\tmedia: " + media)
	print("\tindex: " + str(index))
	print("\tname: " + name)
	signaling_ws.send_ice_candidate(media, index, name)

func on_sdp_answer(sdp: String):
	print("on_sdp_answer")
	var err = p1.set_remote_description("answer", sdp)
	if err != OK:
		print("error while setting remote description: " + err)

func on_remote_ice_candidate(media: String, index: int, name: String):
	print("on_remote_ice_candidate")
	print("\tmedia: " + media)
	print("\tindex: " + str(index))
	print("\tname: " + name)
	p1.add_ice_candidate(media, index, name)

func _ready():
	signaling_ws.on_sdp_answer.connect(on_sdp_answer)
	signaling_ws.on_ice_candidate.connect(on_remote_ice_candidate)
	p1.session_description_created.connect(on_session_description_created)
	p1.ice_candidate_created.connect(on_ice_candidate_created)
	
	var err = p1.create_offer()
	if err != OK:
		print("Error connecting p1 offer")
	

func _process(_delta):
	p1.poll()
	signaling_ws.poll()
	
	var chat_channel_state = chat_channel.get_ready_state()
	
	print(chat_channel_state)
	
	# Check for messages
	if chat_channel_state == WebRTCDataChannel.STATE_OPEN:
		print("..sending packet..")
		chat_channel.put_packet("Hello, World!".to_utf8_buffer())
		
		if chat_channel.get_available_packet_count() > 0:
			print("P1 received: ", chat_channel.get_packet().get_string_from_utf8())
		
