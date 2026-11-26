class_name WebrtcSignalingConnection
extends Node

signal on_sdp_answer(sdp: String)
signal on_ice_candidate(media: String, index: int, name: String)

var ws_url: String = "ws://localhost:3000/ws"
var ws = WebSocketPeer.new()
var preopen_buffered_sdp_offers: Array[String] = []
var preopen_buffered_ice_candidates: Array[Dictionary] = []

func _init() -> void:
	var err = ws.connect_to_url(ws_url)
	if err == OK:
		print("Connecting to %s..." % ws_url)
	
	pass

func poll():
	ws.poll()
	var state = ws.get_ready_state()
	
	if state == WebSocketPeer.STATE_CONNECTING:
		print("Websocket connection is still connecting")
	elif state == WebSocketPeer.STATE_CLOSING:
		print("Websocket connection is closing")
	elif state == WebSocketPeer.STATE_CLOSED:
		var code = ws.get_close_code()
		print("WebSocket closed with code: %d. Clean: %s" % [code, code != -1])
	elif state == WebSocketPeer.STATE_OPEN:
		if !preopen_buffered_sdp_offers.is_empty():
			print("preopen_buffered_sdp_offers is not empty, sending now")
			
			for sdp_offer in preopen_buffered_sdp_offers:
				ws.send_text(JSON.stringify({
					"type": "SdpOffer",
					"value": sdp_offer
				}))
			
			preopen_buffered_sdp_offers.clear()
		
		if !preopen_buffered_ice_candidates.is_empty():
			print("preopen_buffered_ice_candidates is not empty, sending now")
			
			for candidate in preopen_buffered_ice_candidates:
				ws.send_text(JSON.stringify({
					"type": "IceCandidate",
					"value": candidate
				}))
				
			preopen_buffered_ice_candidates.clear()
		
		if ws.get_available_packet_count() == 0:
			return
		
		var packet = ws.get_packet()
		
		if ws.was_string_packet():
			var packet_text = packet.get_string_from_utf8()
			print("< Got text data from server: %s" % packet_text)
			
			var res = JSON.parse_string(packet_text)
			if res == null:
				print("Failed to parse text data")
			elif res is Dictionary:
				if !res.has_all(["type", "value"]):
					print("invalid packet format")
					return
				
				var type = res.get("type")
				var value = res.get("value")
				
				if type == "SdpAnswer":
					on_sdp_answer.emit(value)
				elif type == "IceCandidate":
					if value == null:
						print("Failed to parse text data")
						return
					elif value is Dictionary:
						if !value.has_all(["sdpMid", "sdpMLineIndex", "candidate"]):
							print("invalid ice format")
							return
						
						on_ice_candidate.emit(
							value.get_or_add("sdpMid", "0"),
							value.get_or_add("sdpMLineIndex", 0),
							value.get("candidate")
						)
		else:
			print("< Got binary data from server: %d bytes" % packet.size())

func send_sdp_offer(sdp_offer: String):
	var state = ws.get_ready_state()
	
	if state == WebSocketPeer.STATE_CONNECTING:
		preopen_buffered_sdp_offers.append(sdp_offer)
		return
	
	ws.send_text(JSON.stringify({
		"type": "SdpOffer",
		"value": sdp_offer
	}))

func send_ice_candidate(media: String, index: int, name: String):
	var state = ws.get_ready_state()
	
	var message: Dictionary = {
		"sdpMid": media,
		"sdpMLineIndex": index,
		"candidate": name,
	}
	
	if state == WebSocketPeer.STATE_CONNECTING:
		preopen_buffered_ice_candidates.append(message)
		return
	
	ws.send_text(JSON.stringify({
		"type": "IceCandidate",
		"value": message
	}))
