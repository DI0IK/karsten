use anyhow::{Context, Result};
use evdev::uinput::VirtualDevice;
use evdev::{AbsInfo, AbsoluteAxisCode, AttributeSet, EventType, InputEvent, KeyCode, UinputAbsSetup};
use tracing::info;

use crate::input::TouchCommand;

const MAX_TOUCH_SLOTS: usize = 10;

#[derive(Default)]
pub struct TouchSession {
    dev: Option<VirtualDevice>,
    active_slots: [bool; MAX_TOUCH_SLOTS],
}

impl TouchSession {
    fn active_count(&self) -> usize {
        self.active_slots.iter().filter(|&&a| a).count()
    }

    pub fn handle(&mut self, cmd: TouchCommand) -> Result<()> {
        match cmd {
            TouchCommand::Configure { width, height } => {
                info!("Creating uinput touchscreen ({width}x{height})");
                self.active_slots = [false; MAX_TOUCH_SLOTS];
                self.dev = Some(build_touchscreen(width as i32, height as i32)?);
            }
            TouchCommand::TouchDown { slot, x, y } => {
                let idx = (slot as usize) % MAX_TOUCH_SLOTS;
                let was_empty = self.active_count() == 0;
                self.active_slots[idx] = true;
                if let Some(d) = self.dev.as_mut() {
                    let mut evs = vec![
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, idx as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_TRACKING_ID.0, idx as i32 + 1),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_X.0, x),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_Y.0, y),
                    ];
                    if was_empty {
                        evs.push(InputEvent::new(EventType::KEY.0, KeyCode::BTN_TOUCH.0, 1));
                    }
                    d.emit(&evs)?;
                }
            }
            TouchCommand::TouchMove { slot, x, y } => {
                let idx = (slot as usize) % MAX_TOUCH_SLOTS;
                if let Some(d) = self.dev.as_mut() {
                    let evs = [
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, idx as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_X.0, x),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_POSITION_Y.0, y),
                    ];
                    d.emit(&evs)?;
                }
            }
            TouchCommand::TouchUp { slot } => {
                let idx = (slot as usize) % MAX_TOUCH_SLOTS;
                self.active_slots[idx] = false;
                let now_empty = self.active_count() == 0;
                if let Some(d) = self.dev.as_mut() {
                    let mut evs = vec![
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_SLOT.0, idx as i32),
                        InputEvent::new(EventType::ABSOLUTE.0, AbsoluteAxisCode::ABS_MT_TRACKING_ID.0, -1),
                    ];
                    if now_empty {
                        evs.push(InputEvent::new(EventType::KEY.0, KeyCode::BTN_TOUCH.0, 0));
                    }
                    d.emit(&evs)?;
                }
            }
            TouchCommand::Sync => {
                if let Some(d) = self.dev.as_mut() {
                    let evs = [InputEvent::new(EventType::SYNCHRONIZATION.0, 0, 0)];
                    d.emit(&evs)?;
                }
            }
        }
        Ok(())
    }
}

fn build_touchscreen(width: i32, height: i32) -> Result<VirtualDevice> {
    let mut keys = AttributeSet::<KeyCode>::new();
    keys.insert(KeyCode::BTN_TOUCH);

    let x_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_POSITION_X,
        AbsInfo::new(0, 0, width.max(1), 0, 0, 1),
    );
    let y_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_POSITION_Y,
        AbsInfo::new(0, 0, height.max(1), 0, 0, 1),
    );
    let slot_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_SLOT,
        AbsInfo::new(0, 0, 9, 0, 0, 0),
    );
    let track_setup = UinputAbsSetup::new(
        AbsoluteAxisCode::ABS_MT_TRACKING_ID,
        AbsInfo::new(0, 0, 65535, 0, 0, 0),
    );

    VirtualDevice::builder()?
        .name("karsten-uibc-touch")
        .with_keys(&keys)?
        .with_absolute_axis(&slot_setup)?
        .with_absolute_axis(&track_setup)?
        .with_absolute_axis(&x_setup)?
        .with_absolute_axis(&y_setup)?
        .build()
        .context("Failed to create uinput touchscreen device")
}
