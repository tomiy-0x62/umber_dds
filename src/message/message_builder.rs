use super::element::*;
use super::{
    submessage::{
        element::{AckNack, Data, Gap, Heartbeat, InfoDestination, InfoTimestamp},
        submessage_flag::{
            AckNackFlag, DataFlag, DataFragFlag, GapFlag, HeartbeatFlag, InfoDestionationFlag,
            InfoTimestampFlag,
        },
        submessage_header::SubMessageHeader,
        EntitySubmessage, InterpreterSubmessage, SubMessage, SubMessageBody, SubMessageKind,
    },
    Header, Message,
};
use crate::dds::key::KeyHash;
use crate::rtps::cache::{CacheChange, PayloadKind};
use crate::structure::{EntityId, GuidPrefix, ParameterId};
use alloc::collections::VecDeque;
use core::cmp::min;
use enumflags2::BitFlags;
use log::error;
use speedy::Endianness;

const UDP_MAX_PACKET_SIZE: usize = 65_535; // 2^16 - 1
const RTPS_MAX_SUBMESSAGE_SIZE: usize = UDP_MAX_PACKET_SIZE; // Umber DDS currently support only UDP as transport
const RTPS_MAX_MESSAGE_SIZE: usize = 14720; // same as Cyclone DDS
const RTPS_MAX_REXMIT_MESSAGE_SIZE: usize = 1456; // same as Cyclone DDS
const RTPS_FRAGMENT_SIZE: usize = 1344; // same as Cyclone DDS
const RTPS_HEADER_SIZE: usize = 20;
const SUBMESSAGE_HEADER_SIZE: usize = 4;
const DATA_FRAG_BODY_HEADER_SIZE: usize = 32;

pub struct MessageBuilder {
    submessages: VecDeque<SubMessage>,
    need_fragment: bool,
    max_message_size: usize,
}

impl MessageBuilder {
    pub fn new() -> Self {
        Self {
            submessages: VecDeque::new(),
            need_fragment: false,
            max_message_size: RTPS_MAX_MESSAGE_SIZE,
        }
    }

    pub fn info_ts(&mut self, endiannes: Endianness, timestamp: Option<Timestamp>) {
        let mut ts_flag = InfoTimestampFlag::from_enndianness(endiannes);
        let mut infots_body_length = 0;
        let ts = match timestamp {
            Some(t) => t,
            None => {
                ts_flag |= InfoTimestampFlag::Invalidate;
                Timestamp::TIME_INVALID
            }
        };
        infots_body_length += 8;
        let info_ts = InfoTimestamp {
            timestamp: Some(ts),
        };
        let ts_body =
            SubMessageBody::Interpreter(InterpreterSubmessage::InfoTimestamp(info_ts, ts_flag));
        let ts_header = SubMessageHeader::new(
            SubMessageKind::INFO_TS as u8,
            ts_flag.bits(),
            infots_body_length,
        );
        let ts_msg = SubMessage {
            header: ts_header,
            body: ts_body,
        };
        self.submessages.push_back(ts_msg);
    }

    pub fn info_dst(&mut self, endiannes: Endianness, destination: GuidPrefix) {
        let dst_flag = InfoDestionationFlag::from_enndianness(endiannes);
        let infodst_body_length = 12;
        let info_dst = InfoDestination {
            guid_prefix: destination,
        };
        let dst_body =
            SubMessageBody::Interpreter(InterpreterSubmessage::InfoDestination(info_dst, dst_flag));
        let dst_header = SubMessageHeader::new(
            SubMessageKind::INFO_DST as u8,
            dst_flag.bits(),
            infodst_body_length,
        );
        let dst_msg = SubMessage {
            header: dst_header,
            body: dst_body,
        };
        self.submessages.push_back(dst_msg);
    }

    pub fn acknack(
        &mut self,
        endiannes: Endianness,
        writer_id: EntityId,
        reader_id: EntityId,
        reader_sn_state: SequenceNumberSet,
        count: Count,
        is_final: bool,
    ) {
        let acknack_body_length = 12 + reader_sn_state.size();
        let acknack = AckNack::new(reader_id, writer_id, reader_sn_state, count);
        let mut acknack_flag = AckNackFlag::from_enndianness(endiannes);
        if is_final {
            acknack_flag |= AckNackFlag::Final;
        }
        let acknack_body = SubMessageBody::Entity(EntitySubmessage::AckNack(acknack, acknack_flag));
        let acknack_header = SubMessageHeader::new(
            SubMessageKind::ACKNACK as u8,
            acknack_flag.bits(),
            acknack_body_length,
        );
        let acknack_msg = SubMessage {
            header: acknack_header,
            body: acknack_body,
        };
        self.submessages.push_back(acknack_msg);
    }

    #[allow(clippy::too_many_arguments)]
    pub fn heartbeat(
        &mut self,
        endiannes: Endianness,
        liveliness: bool,
        writer_id: EntityId,
        reader_id: EntityId,
        first_sn: SequenceNumber,
        last_sn: SequenceNumber,
        count: Count,
        is_final: bool,
    ) {
        let heartbeat_body_length = 28;
        let hb = Heartbeat::new(
            reader_id, writer_id, first_sn, last_sn, count, None, None, None, None, None,
        );
        let mut hb_flag = HeartbeatFlag::from_enndianness(endiannes);
        if is_final {
            hb_flag |= HeartbeatFlag::Final;
        }
        if liveliness {
            hb_flag |= HeartbeatFlag::Liveliness;
        }
        let hb_body = SubMessageBody::Entity(EntitySubmessage::HeartBeat(hb, hb_flag));
        let hb_header = SubMessageHeader::new(
            SubMessageKind::HEARTBEAT as u8,
            hb_flag.bits(),
            heartbeat_body_length,
        );
        let hb_msg = SubMessage {
            header: hb_header,
            body: hb_body,
        };
        self.submessages.push_back(hb_msg);
    }

    pub fn data(
        &mut self,
        endiannes: Endianness,
        writer_id: EntityId,
        reader_id: EntityId,
        cache_change: &CacheChange,
        key_hash: Option<KeyHash>,
        resend: bool,
    ) {
        let message_size_limit = if resend {
            RTPS_MAX_REXMIT_MESSAGE_SIZE
        } else {
            RTPS_MAX_MESSAGE_SIZE
        };
        self.max_message_size = min(self.max_message_size, message_size_limit);

        let mut data_flag = DataFlag::from_enndianness(endiannes);
        let payload_length;
        let serialized_payload = cache_change.data_value();
        if let Some(payload) = serialized_payload {
            match cache_change.payload_kind {
                PayloadKind::Data => {
                    payload_length = 4 + payload.value.len();
                    data_flag |= DataFlag::Data;
                }
                PayloadKind::Key => {
                    payload_length = 4 + payload.value.len();
                    data_flag |= DataFlag::Key;
                }
                PayloadKind::Empty => payload_length = 0,
            }
        } else {
            payload_length = 0;
        }
        let mut have_inline_qos = false;
        let mut inline_qos_params = ParameterList::new();
        let mut inline_qos_len = 0;
        let mut add_key_cache = false;
        if let Some(kh) = key_hash {
            data_flag |= DataFlag::InlineQos;
            have_inline_qos = true;
            let kh_param = Parameter::new(ParameterId::PID_KEY_HASH, kh.to_vec_u8());
            inline_qos_params.add_parameter(kh_param);
            inline_qos_len += 20;
            add_key_cache = true;
        }
        if let Some(iq) = cache_change.inline_qos.as_ref() {
            data_flag |= DataFlag::InlineQos;
            have_inline_qos = true;
            for param in &iq.as_parameter_list().parameters {
                match param.parameter_id {
                    ParameterId::PID_STATUS_INFO => {
                        inline_qos_params.add_parameter(param.clone());
                        inline_qos_len += 8;
                    }
                    ParameterId::PID_KEY_HASH => {
                        if !add_key_cache {
                            inline_qos_params.add_parameter(param.clone());
                            inline_qos_len += 20;
                        }
                    }
                    pid => panic!(
                        "MessageBuilder receive unkown inlineQos whose pid is 0x{:02x}",
                        pid.value
                    ),
                }
            }
        }
        let inline_qos = if have_inline_qos {
            inline_qos_len += 4; // sentinel
            Some(inline_qos_params)
        } else {
            None
        };

        let data = Data::new(
            reader_id,
            writer_id,
            cache_change.sequence_number,
            inline_qos.clone(),
            serialized_payload.cloned(),
        );
        let data_body = SubMessageBody::Entity(EntitySubmessage::Data(data, data_flag));
        // extra_flags(2), octets_to_inlineQos(2), reader_id(4), writer_id(4), writer_sn(8) octet
        let data_body_length = 2 + 2 + 4 + 4 + 8 + inline_qos_len + payload_length;
        let current_message_size = RTPS_HEADER_SIZE
            + self
                .submessages
                .iter()
                .map(|submessage| {
                    SUBMESSAGE_HEADER_SIZE + submessage.header.get_content_len() as usize
                })
                .sum::<usize>();
        if data_body_length > RTPS_MAX_SUBMESSAGE_SIZE
            || current_message_size + SUBMESSAGE_HEADER_SIZE + data_body_length > message_size_limit
        {
            let Some(serialized_payload) = serialized_payload else {
                error!("cannot fragment an oversized DATA submessage without a payload");
                return;
            };
            if !data_flag.contains(DataFlag::Data) && !data_flag.contains(DataFlag::Key) {
                error!("cannot fragment an oversized DATA submessage without DATA or KEY");
                return;
            }
            if let Err(error) = self.data_frag(
                cache_change,
                serialized_payload,
                inline_qos,
                inline_qos_len,
                reader_id,
                writer_id,
                data_flag,
                resend,
            ) {
                error!("failed to fragment DATA submessage: {error}");
            }
        } else {
            let data_header = SubMessageHeader::new(
                SubMessageKind::DATA as u8,
                data_flag.bits(),
                data_body_length as u16,
            );
            let data_msg = SubMessage {
                header: data_header,
                body: data_body,
            };
            self.submessages.push_back(data_msg);
        }
    }

    fn data_frag(
        &mut self,
        cache_change: &CacheChange,
        serialized_payload: &SerializedPayload,
        inline_qos: Option<ParameterList>,
        inline_qos_len: usize,
        reader_id: EntityId,
        writer_id: EntityId,
        data_flag: BitFlags<DataFlag>,
        resend: bool,
    ) -> Result<(), &'static str> {
        let mut sp = serialized_payload.to_bytes();
        if sp.is_empty() {
            return Err("serialized payload is empty");
        }
        let data_size =
            u32::try_from(sp.len()).map_err(|_| "serialized payload length exceeds u32")?;

        self.need_fragment = true;

        let mut fragment_starting_num = 1;
        loop {
            let is_first_fragment = fragment_starting_num == 1;
            let fragment_inline_qos_len = if is_first_fragment { inline_qos_len } else { 0 };
            let max_message_size = if resend {
                RTPS_MAX_REXMIT_MESSAGE_SIZE
            } else {
                RTPS_MAX_MESSAGE_SIZE
            };
            let fragment_payload_limit =
                max_fragment_payload_size(max_message_size, fragment_inline_qos_len)
                    .ok_or("DATA_FRAG headers and inline QoS exceed the message size limit")?;
            let split = min(fragment_payload_limit, sp.len());
            let body = sp.split_to(split);
            let fragment_count = ((split + RTPS_FRAGMENT_SIZE - 1) / RTPS_FRAGMENT_SIZE) as u16;
            // extra_flags(2), octets_to_inlineQos(2), reader_id(4), writer_id(4), writer_sn(8), fragment_starting_num(4), fragment_in_submessage(2), fragment_size(2), sample_size(4)
            let datafrag_body_length = DATA_FRAG_BODY_HEADER_SIZE + fragment_inline_qos_len + split;
            let datafrag = DataFrag::new(
                reader_id,
                writer_id,
                cache_change.sequence_number,
                fragment_starting_num,
                fragment_count,
                data_size,
                RTPS_FRAGMENT_SIZE as u16,
                if is_first_fragment {
                    inline_qos.clone()
                } else {
                    None
                },
                body,
            );
            fragment_starting_num += fragment_count as u32;
            let mut datafrag_flag = DataFragFlag::from_data_flags(data_flag);
            if !is_first_fragment {
                datafrag_flag.remove(DataFragFlag::InlineQos);
            }
            let datafrag_body =
                SubMessageBody::Entity(EntitySubmessage::DataFrag(datafrag, datafrag_flag));
            let datafrag_header = SubMessageHeader::new(
                SubMessageKind::DATA_FRAG as u8,
                datafrag_flag.bits(),
                datafrag_body_length as u16,
            );
            let datafrag_msg = SubMessage {
                header: datafrag_header,
                body: datafrag_body,
            };
            self.submessages.push_back(datafrag_msg);
            if sp.is_empty() {
                break;
            }
        }
        Ok(())
    }

    pub fn gap(
        &mut self,
        endiannes: Endianness,
        writer_id: EntityId,
        reader_id: EntityId,
        gap_start: SequenceNumber,
        gap_list: SequenceNumberSet,
    ) {
        let gap_body_length = 16 + gap_list.size();
        let gap = Gap::new(reader_id, writer_id, gap_start, gap_list);
        let gap_flag = GapFlag::from_enndianness(endiannes);
        let gap_body = SubMessageBody::Entity(EntitySubmessage::Gap(gap, gap_flag));
        let gap_header =
            SubMessageHeader::new(SubMessageKind::GAP as u8, gap_flag.bits(), gap_body_length);
        let gap_msg = SubMessage {
            header: gap_header,
            body: gap_body,
        };
        self.submessages.push_back(gap_msg);
    }

    pub fn build(mut self, self_guid_prefix: GuidPrefix) -> Vec<Message> {
        let header = Header::new(self_guid_prefix);
        if !self.need_fragment {
            vec![Message {
                header: header,
                submessages: self.submessages,
            }]
        } else {
            let mut msgs = Vec::new();
            loop {
                let mut submsgs = VecDeque::new();
                let mut total_size = RTPS_HEADER_SIZE;
                loop {
                    let Some(next_submessage) = self.submessages.front() else {
                        break;
                    };
                    let next_size =
                        SUBMESSAGE_HEADER_SIZE + next_submessage.header.get_content_len() as usize;
                    if !submsgs.is_empty() && total_size + next_size > self.max_message_size {
                        break;
                    }
                    let submessage = self.submessages.pop_front().unwrap();
                    total_size += next_size;
                    submsgs.push_back(submessage);
                    if self.submessages.is_empty() {
                        break;
                    }
                }
                msgs.push(Message {
                    header,
                    submessages: submsgs,
                });
                if self.submessages.is_empty() {
                    break;
                }
            }
            msgs
        }
    }
}

fn max_fragment_payload_size(max_message_size: usize, inline_qos_len: usize) -> Option<usize> {
    let overhead =
        RTPS_HEADER_SIZE + SUBMESSAGE_HEADER_SIZE + DATA_FRAG_BODY_HEADER_SIZE + inline_qos_len;
    let available = max_message_size.checked_sub(overhead)?;
    let fragment_count = available / RTPS_FRAGMENT_SIZE;
    (fragment_count > 0).then_some(fragment_count * RTPS_FRAGMENT_SIZE)
}
