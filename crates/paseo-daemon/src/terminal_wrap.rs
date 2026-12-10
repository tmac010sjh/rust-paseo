//! Read-only snapshot of incoming-wrap metadata owned by the vt100 grids.
//! No parser event or scrolling operation writes a second wrap sidecar.
pub(crate) struct TerminalWrap {
    pub normal: Vec<bool>,
    pub alternate: Vec<bool>,
}

impl TerminalWrap {
    pub fn from_screen(screen: &vt100::Screen) -> Self {
        Self {
            normal: screen.incoming_wraps(false),
            alternate: screen.incoming_wraps(true),
        }
    }
}
