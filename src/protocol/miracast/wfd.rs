/// WFD Device Type for `wpa_supplicant` `WFDIEs` subelement 0 (WFD Device Information).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WfdDeviceType {
    PrimarySource,
    PrimarySink,
}

impl WfdDeviceType {
    /// Device Information bitfield (WFA WFD Technical Specification 5.1.2).
    const fn device_info_bits(self) -> u16 {
        match self {
            // Device type = 0 (WFD Source), WFD Session Available = 01 (bit 4)
            Self::PrimarySource => 0x0010,
            // Device type = 1 (Primary Sink), WFD Session Available = 01 (bit 4), Audio supported (bit 10 = 0), HDCP = 0 (bit 8 = 0)
            Self::PrimarySink => 0x0011,
        }
    }
}

/// Build the 9-byte WFD Device Information subelement (ID 0, length 6) for `wpa_supplicant` `WFDIEs`.
pub fn build_wfd_ies(device_type: WfdDeviceType, control_port: u16, max_throughput_mbps: u16) -> Vec<u8> {
    let dev_info = device_type.device_info_bits().to_be_bytes();
    let port = control_port.to_be_bytes();
    let throughput = max_throughput_mbps.to_be_bytes();
    vec![
        0x00, // Subelement ID: WFD Device Information
        0x00,
        0x06, // Length: 6 bytes
        dev_info[0],
        dev_info[1],
        port[0],
        port[1],
        throughput[0],
        throughput[1],
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_source_and_sink_wfd_ies() {
        assert_eq!(
            build_wfd_ies(WfdDeviceType::PrimarySource, 7236, 200),
            b"\x00\x00\x06\x00\x10\x1c\x44\x00\xc8"
        );
        assert_eq!(
            build_wfd_ies(WfdDeviceType::PrimarySink, 7236, 200),
            b"\x00\x00\x06\x00\x11\x1c\x44\x00\xc8"
        );
    }
}
