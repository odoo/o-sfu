//! Declarations that keep each label set and metric family in one place.

/// Declares a label enum, or adopts one defined elsewhere, as a [`LabelSet`].
///
/// The `enum` form defines the enum. The `impl` form adopts an existing enum,
/// such as an `o_sfu_model` vocabulary type, without a relabel wrapper.
/// Variant order is export order. A string names one label and a tuple names
/// two.
///
/// [`LabelSet`]: super::LabelSet
macro_rules! metric_labels {
    (
        $(#[$meta:meta])*
        $vis:vis enum $label:ident: $names:tt {
            $($(#[$variant_meta:meta])* $variant:ident => $values:tt),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis enum $label {
            $($(#[$variant_meta])* $variant),+
        }

        $crate::metrics::macros::metric_labels!(impl $label: $names { $($variant => $values),+ });
    };
    (impl $label:ty: $name:literal { $($variant:ident => $value:literal),+ $(,)? }) => {
        $crate::metrics::macros::metric_labels!(@slots $label {
            $($variant => [($name, $value)]),+
        });
    };
    (
        impl $label:ty: ($first:literal, $second:literal) {
            $($variant:ident => ($first_value:literal, $second_value:literal)),+ $(,)?
        }
    ) => {
        $crate::metrics::macros::metric_labels!(@slots $label {
            $($variant => [($first, $first_value), ($second, $second_value)]),+
        });
    };
    (@slots $label:ty { $($variant:ident => [$(($name:literal, $value:literal)),+]),+ }) => {
        const _: () = {
            #[expect(non_snake_case, reason = "each slot is named after its label variant")]
            pub struct Slots<T> {
                $($variant: T),+
            }

            impl $crate::metrics::LabelSet for $label {
                type Slots<T> = Slots<T>;
                const ALL: &'static [Self] = &[$(Self::$variant),+];

                fn labels(self) -> &'static [$crate::metrics::Label] {
                    match self {
                        $(Self::$variant => &const { [$($crate::metrics::Label::new($name, $value)),+] }),+
                    }
                }

                fn slots<T>(mut init: impl FnMut(Self) -> T) -> Slots<T> {
                    Slots { $($variant: init(Self::$variant)),+ }
                }

                fn slot<T>(slots: &Slots<T>, label: Self) -> &T {
                    match label {
                        $(Self::$variant => &slots.$variant),+
                    }
                }

                fn slot_mut<T>(slots: &mut Slots<T>, label: Self) -> &mut T {
                    match label {
                        $(Self::$variant => &mut slots.$variant),+
                    }
                }
            }
        };
    };
}

/// Declares histogram buckets as an `le` label set with inclusive bounds.
macro_rules! duration_buckets {
    (
        $(#[$meta:meta])*
        $vis:vis enum $buckets:ident {
            $($variant:ident => ($bound:expr, $le:literal)),+ $(,)?
        }
    ) => {
        $crate::metrics::macros::metric_labels! {
            $(#[$meta])*
            $vis enum $buckets: "le" { $($variant => $le),+ }
        }

        impl $crate::metrics::DurationBuckets for $buckets {
            fn upper_bound(self) -> ::core::time::Duration {
                match self {
                    $(Self::$variant => $bound),+
                }
            }
        }
    };
}

/// Declares the metric families of one domain in export order.
///
/// Generates the domain `MetricName` with its metadata and an `export` method
/// on the group. `$this` names the group and each family's value must
/// implement `ExportSamples`. The optional argument carries values supplied
/// at export time.
macro_rules! metric_families {
    (
        $domain:ident: $group:ty as $this:ident $(, $arg:ident: $arg_ty:ty)? {
            $($variant:ident($kind:ident, $name:literal, $help:literal) => $value:expr),+ $(,)?
        }
    ) => {
        /// Metric families of this domain in export order.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum MetricName {
            $(
                #[doc = concat!("`", $name, "`\n\n", $help)]
                $variant,
            )+
        }

        impl MetricName {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $name),+
                }
            }

            #[must_use]
            pub const fn help(self) -> &'static str {
                match self {
                    $(Self::$variant => $help),+
                }
            }

            #[must_use]
            pub const fn kind(self) -> $crate::metrics::MetricKind {
                match self {
                    $(Self::$variant => $crate::metrics::MetricKind::$kind),+
                }
            }
        }

        impl From<MetricName> for $crate::metrics::MetricName {
            fn from(name: MetricName) -> Self {
                Self::$domain(name)
            }
        }

        impl $group {
            pub(crate) fn export(
                &self,
                $($arg: $arg_ty,)?
                sink: &mut impl $crate::metrics::MetricSink,
            ) {
                let $this = self;
                $(
                    sink.family(MetricName::$variant.into());
                    $crate::metrics::ExportSamples::export(&$value, sink);
                )+
            }
        }
    };
}

pub(super) use duration_buckets;
pub(super) use metric_families;
pub(super) use metric_labels;
