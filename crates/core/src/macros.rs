#[macro_export]
macro_rules! source {
    (
        $(#[$meta:meta])*
        pub struct $name:ident<$life:lifetime>($schema:literal) {
            $($field:ident $(as $label:literal)?: $type:ty => $node:expr,)+
        }
        $(sizing |$this:ident| $sizing:block)?
        $(metadata |$own:ident| $metadata:block)?
        $(unset |$bare:ident| $unset:block)?
        $(cloud [$($id:literal),+ $(,)?])?
    ) => {
        $(#[$meta])*
        #[derive(serde::Serialize)]
        pub struct $name<$life> {
            $($(#[serde(rename = $label)])? pub $field: $type,)+
        }

        impl $crate::Source for $name<'_> {
            $(const CLOUD_ID: &'static [&'static str] = &[$($id),+];)?

            fn schema() -> $crate::Schema<'static> {
                $crate::Schema::logical($crate::Type::Struct, $schema)
                    $(.field($crate::source!(@label $field $($label)?), $node))+
            }

            fn write_field<M: serde::ser::SerializeMap>(
                &self,
                field: &str,
                name: &str,
                map: &mut M,
            ) -> Result<(), M::Error> {
                match field {
                    $(
                        $crate::source!(@pattern $field $($label)?) => {
                            map.serialize_entry(name, &self.$field)
                        }
                    )+
                    _ => Ok(()),
                }
            }

            fn write_all<M: serde::ser::SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
                $(map.serialize_entry($crate::source!(@label $field $($label)?), &self.$field)?;)+
                Ok(())
            }

            $(fn sizing(&self) -> (usize, u64) {
                let $this = self;
                $sizing
            })?

            $(fn metadata(&self) -> $crate::Metadata {
                let $own = self;
                $metadata
            })?

            $(fn unset(&self) -> &'static [&'static str] {
                let $bare = self;
                $unset
            })?
        }
    };
    (@label $field:ident $label:literal) => { $label };
    (@label $field:ident) => { stringify!($field) };
    (@pattern $field:ident $label:literal) => { $label };
    (@pattern $field:ident) => { stringify!($field) };
}
