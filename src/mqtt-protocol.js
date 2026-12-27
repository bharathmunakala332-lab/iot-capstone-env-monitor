'use strict';

/**
 * Minimal MQTT 3.1.1 binary packet encoder and streaming decoder.
 *
 * Supports:
 * - CONNECT / CONNACK (username, password, Last Will and Testament)
 * - PUBLISH (QoS 0/1, DUP, RETAIN) / PUBACK
 * - SUBSCRIBE / SUBACK (QoS 0/1, + and # wildcards)
 * - PINGREQ / PINGRESP
 * - DISCONNECT
 */

const PACKET_TYPES = {
  CONNECT: 1,
  CONNACK: 2,
  PUBLISH: 3,
  PUBACK: 4,
  SUBSCRIBE: 8,
  SUBACK: 9,
  PINGREQ: 12,
  PINGRESP: 13,
  DISCONNECT: 14,
};

function encodeRemainingLength(length) {
  const bytes = [];
  let x = length;
  do {
    let encodedByte = x % 128;
    x = Math.floor(x / 128);
    if (x > 0) encodedByte |= 0x80;
    bytes.push(encodedByte);
  } while (x > 0);
  return Buffer.from(bytes);
}

function decodeRemainingLength(buffer, offset) {
  let multiplier = 1;
  let value = 0;
  let index = offset;
  let encodedByte;

  do {
    if (index >= buffer.length) return null;
    encodedByte = buffer[index++];
    value += (encodedByte & 0x7f) * multiplier;
    if (multiplier > 128 * 128 * 128) {
      throw new Error('Malformed MQTT remaining length');
    }
    multiplier *= 128;
  } while ((encodedByte & 0x80) !== 0);

  return { length: value, nextOffset: index };
}

function encodeString(str) {
  const strBuf = Buffer.from(String(str), 'utf8');
  const lenBuf = Buffer.allocUnsafe(2);
  lenBuf.writeUInt16BE(strBuf.length, 0);
  return Buffer.concat([lenBuf, strBuf]);
}

function decodeString(buffer, offset) {
  if (offset + 2 > buffer.length) {
    throw new Error('Malformed MQTT string length');
  }
  const len = buffer.readUInt16BE(offset);
  if (offset + 2 + len > buffer.length) {
    throw new Error('Malformed MQTT string payload');
  }
  return {
    value: buffer.toString('utf8', offset + 2, offset + 2 + len),
    nextOffset: offset + 2 + len,
  };
}

function buildPacket(type, flags, body = Buffer.alloc(0)) {
  const header = Buffer.from([((type & 0x0f) << 4) | (flags & 0x0f)]);
  const remLen = encodeRemainingLength(body.length);
  return Buffer.concat([header, remLen, body]);
}

function encodeConnect({
  clientId,
  keepAlive = 30,
  cleanSession = true,
  username = '',
  password = '',
  will = null,
}) {
  const hasUsername = Boolean(username);
  const hasPassword = Boolean(hasUsername && password);
  const hasWill = Boolean(will && will.topic);

  let connectFlags = cleanSession ? 0x02 : 0x00;
  if (hasWill) {
    connectFlags |= 0x04;
    connectFlags |= ((will.qos ?? 1) & 0x03) << 3;
    if (will.retain) connectFlags |= 0x20;
  }
  if (hasPassword) connectFlags |= 0x40;
  if (hasUsername) connectFlags |= 0x80;

  const keepAliveBuf = Buffer.allocUnsafe(2);
  keepAliveBuf.writeUInt16BE(keepAlive, 0);

  const parts = [
    encodeString('MQTT'),
    Buffer.from([0x04]), // MQTT 3.1.1
    Buffer.from([connectFlags]),
    keepAliveBuf,
    encodeString(clientId),
  ];

  if (hasWill) {
    parts.push(encodeString(will.topic));
    const willMsg = Buffer.isBuffer(will.payload)
      ? will.payload
      : Buffer.from(String(will.payload ?? ''), 'utf8');
    const lenBuf = Buffer.allocUnsafe(2);
    lenBuf.writeUInt16BE(willMsg.length, 0);
    parts.push(lenBuf, willMsg);
  }
  if (hasUsername) {
    parts.push(encodeString(username));
  }
  if (hasPassword) {
    parts.push(encodeString(password));
  }

  return buildPacket(PACKET_TYPES.CONNECT, 0, Buffer.concat(parts));
}

function encodeConnack({ sessionPresent = false, returnCode = 0 } = {}) {
  const body = Buffer.from([sessionPresent ? 0x01 : 0x00, returnCode & 0xff]);
  return buildPacket(PACKET_TYPES.CONNACK, 0, body);
}

function encodePublish({ topic, payload, qos = 1, dup = false, retain = false, packetId = 1 }) {
  const flags =
    (dup ? 0x08 : 0x00) |
    ((qos & 0x03) << 1) |
    (retain ? 0x01 : 0x00);

  const parts = [encodeString(topic)];
  if (qos > 0) {
    const idBuf = Buffer.allocUnsafe(2);
    idBuf.writeUInt16BE(packetId & 0xffff, 0);
    parts.push(idBuf);
  }
  const payloadBuf = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), 'utf8');
  parts.push(payloadBuf);

  return buildPacket(PACKET_TYPES.PUBLISH, flags, Buffer.concat(parts));
}

function encodePuback(packetId) {
  const body = Buffer.allocUnsafe(2);
  body.writeUInt16BE(packetId & 0xffff, 0);
  return buildPacket(PACKET_TYPES.PUBACK, 0, body);
}

function encodeSubscribe({ packetId, subscriptions }) {
  const idBuf = Buffer.allocUnsafe(2);
  idBuf.writeUInt16BE(packetId & 0xffff, 0);
  const parts = [idBuf];
  for (const sub of subscriptions) {
    parts.push(encodeString(sub.topic));
    parts.push(Buffer.from([sub.qos & 0x03]));
  }
  return buildPacket(PACKET_TYPES.SUBSCRIBE, 0x02, Buffer.concat(parts));
}

function encodeSuback({ packetId, returnCodes }) {
  const idBuf = Buffer.allocUnsafe(2);
  idBuf.writeUInt16BE(packetId & 0xffff, 0);
  return buildPacket(PACKET_TYPES.SUBACK, 0, Buffer.concat([idBuf, Buffer.from(returnCodes)]));
}

function encodePingreq() {
  return buildPacket(PACKET_TYPES.PINGREQ, 0);
}

function encodePingresp() {
  return buildPacket(PACKET_TYPES.PINGRESP, 0);
}

function encodeDisconnect() {
  return buildPacket(PACKET_TYPES.DISCONNECT, 0);
}

function decodePacket(type, flags, body) {
  switch (type) {
    case PACKET_TYPES.CONNECT: {
      const proto = decodeString(body, 0);
      if (proto.nextOffset + 4 > body.length) {
        throw new Error('Malformed CONNECT variable header');
      }
      const protocolLevel = body[proto.nextOffset];
      const connectFlags = body[proto.nextOffset + 1];
      const keepAlive = body.readUInt16BE(proto.nextOffset + 2);
      const client = decodeString(body, proto.nextOffset + 4);
      let offset = client.nextOffset;

      const hasWill = (connectFlags & 0x04) !== 0;
      const willQos = (connectFlags >> 3) & 0x03;
      const willRetain = (connectFlags & 0x20) !== 0;
      const hasPassword = (connectFlags & 0x40) !== 0;
      const hasUsername = (connectFlags & 0x80) !== 0;

      let will = null;
      if (hasWill) {
        const willTopic = decodeString(body, offset);
        const willPayload = decodeString(body, willTopic.nextOffset);
        will = {
          topic: willTopic.value,
          payload: Buffer.from(willPayload.value, 'utf8'),
          qos: willQos,
          retain: willRetain,
        };
        offset = willPayload.nextOffset;
      }

      let username = null;
      if (hasUsername) {
        const userInfo = decodeString(body, offset);
        username = userInfo.value;
        offset = userInfo.nextOffset;
      }

      let password = null;
      if (hasPassword) {
        const passInfo = decodeString(body, offset);
        password = passInfo.value;
        offset = passInfo.nextOffset;
      }

      return {
        type: 'CONNECT',
        protocolName: proto.value,
        protocolLevel,
        cleanSession: (connectFlags & 0x02) !== 0,
        keepAlive,
        clientId: client.value,
        will,
        username,
        password,
      };
    }

    case PACKET_TYPES.CONNACK: {
      if (body.length < 2) throw new Error('Malformed CONNACK');
      return {
        type: 'CONNACK',
        sessionPresent: (body[0] & 0x01) !== 0,
        returnCode: body[1],
      };
    }

    case PACKET_TYPES.PUBLISH: {
      const dup = (flags & 0x08) !== 0;
      const qos = (flags >> 1) & 0x03;
      const retain = (flags & 0x01) !== 0;
      const topicInfo = decodeString(body, 0);
      let offset = topicInfo.nextOffset;
      let packetId = null;
      if (qos > 0) {
        if (offset + 2 > body.length) throw new Error('Malformed PUBLISH packetId');
        packetId = body.readUInt16BE(offset);
        offset += 2;
      }
      return {
        type: 'PUBLISH',
        dup,
        qos,
        retain,
        topic: topicInfo.value,
        packetId,
        payload: body.subarray(offset),
      };
    }

    case PACKET_TYPES.PUBACK: {
      if (body.length < 2) throw new Error('Malformed PUBACK');
      return {
        type: 'PUBACK',
        packetId: body.readUInt16BE(0),
      };
    }

    case PACKET_TYPES.SUBSCRIBE: {
      if (body.length < 2) throw new Error('Malformed SUBSCRIBE');
      const packetId = body.readUInt16BE(0);
      let offset = 2;
      const subscriptions = [];
      while (offset < body.length) {
        const topicInfo = decodeString(body, offset);
        const qos = body[topicInfo.nextOffset];
        subscriptions.push({ topic: topicInfo.value, qos });
        offset = topicInfo.nextOffset + 1;
      }
      return {
        type: 'SUBSCRIBE',
        packetId,
        subscriptions,
      };
    }

    case PACKET_TYPES.SUBACK: {
      if (body.length < 2) throw new Error('Malformed SUBACK');
      const packetId = body.readUInt16BE(0);
      return {
        type: 'SUBACK',
        packetId,
        returnCodes: Array.from(body.subarray(2)),
      };
    }

    case PACKET_TYPES.PINGREQ:
      return { type: 'PINGREQ' };

    case PACKET_TYPES.PINGRESP:
      return { type: 'PINGRESP' };

    case PACKET_TYPES.DISCONNECT:
      return { type: 'DISCONNECT' };

    default:
      return { type: 'UNKNOWN', rawType: type, flags, body };
  }
}

class MqttFrameParser {
  constructor() {
    this.buffer = Buffer.alloc(0);
  }

  push(chunk) {
    this.buffer = this.buffer.length === 0 ? chunk : Buffer.concat([this.buffer, chunk]);
    const packets = [];

    while (this.buffer.length >= 2) {
      const byte0 = this.buffer[0];
      const type = (byte0 >> 4) & 0x0f;
      const flags = byte0 & 0x0f;

      const lenInfo = decodeRemainingLength(this.buffer, 1);
      if (!lenInfo) break;

      const totalLength = lenInfo.nextOffset + lenInfo.length;
      if (this.buffer.length < totalLength) break;

      const body = this.buffer.subarray(lenInfo.nextOffset, totalLength);
      packets.push(decodePacket(type, flags, body));
      this.buffer = this.buffer.subarray(totalLength);
    }

    return packets;
  }
}

function topicMatches(filter, topic) {
  if (filter === topic) return true;
  const filterLevels = filter.split('/');
  const topicLevels = topic.split('/');

  for (let i = 0; i < filterLevels.length; i++) {
    const f = filterLevels[i];
    if (f === '#') return true;
    if (i >= topicLevels.length) return false;
    if (f !== '+' && f !== topicLevels[i]) return false;
  }
  return filterLevels.length === topicLevels.length;
}

module.exports = {
  PACKET_TYPES,
  encodeConnect,
  encodeConnack,
  encodePublish,
  encodePuback,
  encodeSubscribe,
  encodeSuback,
  encodePingreq,
  encodePingresp,
  encodeDisconnect,
  MqttFrameParser,
  topicMatches,
};
