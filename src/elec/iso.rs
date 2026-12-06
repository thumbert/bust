use once_cell::sync::Lazy;

pub static ISONE: Lazy<Iso> = Lazy::new(|| Iso {
    name: "ISONE",
    tz: jiff::tz::TimeZone::get("America/New_York").unwrap(),
});

pub static IESO: Lazy<Iso> = Lazy::new(|| Iso {
    name: "IESO",
    tz: jiff::tz::TimeZone::fixed(jiff::tz::offset(-5)),
});

pub struct Iso {
    pub name: &'static str,
    pub tz: jiff::tz::TimeZone,
}
